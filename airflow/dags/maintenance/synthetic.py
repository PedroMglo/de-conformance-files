"""Manual, opt-in synthetic consumer; no production business data."""
import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow.sdk import Asset, Param, TaskGroup, dag, task

PROJECT = 'conformance-files'
PUBLIC = json.loads(os.environ['AIRFLOW_CONN_CONFORMANCE_FILES_DBT'])
TABLE = Asset(uri=f"postgres://{PUBLIC['host']}:{PUBLIC['port']}/{PUBLIC['schema']}/marts/observation_totals")
PARENT = ('{{ macros.OpenLineageProviderPlugin.lineage_job_namespace() }}',
          '{{ macros.OpenLineageProviderPlugin.lineage_job_name(task_instance) }}',
          '{{ macros.OpenLineageProviderPlugin.lineage_run_id(task_instance) }}')

@dag(dag_id=PROJECT+'.synthetic.materialize',schedule=None,
     start_date=datetime(2026,1,1,tzinfo=UTC),catchup=False,
     is_paused_upon_creation=True,max_active_runs=1,max_active_tasks=1,
     dagrun_timeout=timedelta(minutes=10),render_template_as_native_obj=True,
     default_args={'owner':PROJECT,'pool':'conformance_files_tasks','retries':1,
                   'retry_delay':timedelta(seconds=10),'execution_timeout':timedelta(minutes=3)},
     description='Consumidor sintético independente, sem dados reais.',
     doc_md='Opt-in obrigatório. dbt gere as dependências SQL; qualidade precede publicação.',
     tags=['project:'+PROJECT,'domain:synthetic','type:conformance','criticality:low'],
     params={'execute_conformance':Param(False,type='boolean'),'hold_seconds':Param(0,type='integer',minimum=0,maximum=120),'batch':Param(1,type='integer',minimum=1,maximum=3)})
def synthetic():
    @task
    def prepare_run():
        import sys
        sys.path.insert(0,str(Path(__file__).resolve().parents[2]))
        from scripts.conformance_files_operations import prepare
        return prepare()
    with TaskGroup('prepare'):
        ready=prepare_run()

    @task
    def build_models(configuration,parent_namespace,parent_job,parent_run):
        import sys
        sys.path.insert(0,str(Path(__file__).resolve().parents[2]))
        from scripts.conformance_files_operations import transform
        transform(configuration,parent_namespace,parent_job,parent_run)
    with TaskGroup('transformation'):
        built=build_models(ready,*PARENT)
    @task(outlets=[TABLE])
    def publish_dataset(configuration):
        import sys
        sys.path.insert(0,str(Path(__file__).resolve().parents[2]))
        from scripts.conformance_files_operations import verify_quality
        verify_quality(configuration)
    with TaskGroup('publish'):
        published=publish_dataset(ready)
    ready >> built >> published

synthetic()
