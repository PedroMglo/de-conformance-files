"""Specialized synthetic consumer operations. Airflow owns scheduling/retries."""
import json
import logging
import os
import subprocess
import time
import uuid
from pathlib import Path

PROJECT='conformance-files'
KEY='conformance_files'
ROOT=Path(__file__).resolve().parents[1]
LOG=logging.getLogger(__name__)


def prepare():
    from airflow.sdk import Variable, get_current_context
    from airflow.sdk.exceptions import AirflowSkipException
    context=get_current_context()
    if context['params']['execute_conformance'] is not True:
        raise AirflowSkipException('Synthetic runs require an explicit opt-in')
    runtime=Variable.get(KEY+'_runtime',deserialize_json=True)
    run_key=str(uuid.uuid5(uuid.NAMESPACE_URL,context['run_id']))
    artifacts=Path(runtime['artifact_root'])/run_key
    artifacts.mkdir(parents=True,exist_ok=True)
    (artifacts/'execution.json').write_text(json.dumps({'project_id':PROJECT,'dag_id':context['dag'].dag_id,'run_id':context['run_id'],'synthetic':True,'environment':runtime['environment'],'code_marker':'files-rollout-v2'}))
    hold=context['params'].get('hold_seconds',0)
    if type(hold) is not int or not 0 <= hold <= 120:
        raise ValueError('Bounded synthetic rollout window required')
    if hold:
        LOG.info('Synthetic continuity window: seconds=%d code_marker=files-rollout-v2',hold)
        time.sleep(hold)
    return {'runtime':runtime,'artifacts':str(artifacts)}


def transform(configuration,parent_namespace,parent_job,parent_run):
    from airflow.sdk import Connection
    runtime=configuration['runtime'];connection=Connection.get(KEY+'_dbt')
    env=os.environ.copy();env['DBT_ENV_SECRET_PASSWORD']=connection.password
    env['DBT_SEND_ANONYMOUS_USAGE_STATS']='false'
    env['OPENLINEAGE_CONTEXT']=json.dumps({'parent':{'run':{'runId':parent_run},'job':{'namespace':parent_namespace,'name':parent_job}}})
    target=Path(configuration['artifacts'])/'dbt';target.mkdir(parents=True,exist_ok=True)
    cmd=[runtime['dbt_binary'],'build','--project-dir',str(ROOT/'dbt'),'--profiles-dir',runtime['dbt_profiles'],'--target-path',str(target),'--log-path',str(target/'logs')]
    result=subprocess.run(cmd,env=env,check=False)
    # Official model lineage from native artifacts, using the same parent task.
    if (target/'run_results.json').exists():
        env['DBT_PROFILES_DIR']=runtime['dbt_profiles']
        subprocess.run([str(Path(runtime['dbt_binary']).with_name('python')),str(ROOT/'scripts/model_lineage.py'),str(ROOT/'dbt'),str(target)],env=env,check=True)
    result.check_returncode()
    LOG.info('dbt invocation=%s artifacts=%s',json.loads((target/'run_results.json').read_text())['metadata']['invocation_id'],target)


def verify_quality(configuration):
    target=Path(configuration['artifacts'])/'dbt'
    result=json.loads((target/'run_results.json').read_text())
    rows=result.get('results',[])
    if not rows or any(row['status'] not in ('success','pass') for row in rows):
        raise RuntimeError('Native dbt results did not authorize publication')
    tests=[row for row in rows if row['unique_id'].startswith('test.')]
    if not tests or not (target/'manifest.json').is_file():
        raise RuntimeError('Required native artifacts/quality results absent')
    LOG.info('Quality passed: tests=%d invocation=%s',len(tests),result['metadata']['invocation_id'])
