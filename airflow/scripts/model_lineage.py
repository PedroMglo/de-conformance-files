"""Official artifact processor with source/SQL facets removed; no custom transport."""
import json
import logging
import os
import sys
from openlineage.client import OpenLineageClient
from openlineage.common.provider.dbt import DbtLocalArtifactProcessor, ParentRunMetadata
processor=DbtLocalArtifactProcessor(project_dir=sys.argv[1],target_path=sys.argv[2],producer='https://github.com/OpenLineage/OpenLineage',job_namespace=os.environ['OPENLINEAGE_NAMESPACE'])
parent=json.loads(os.environ['OPENLINEAGE_CONTEXT'])['parent']
processor.dbt_run_metadata=ParentRunMetadata(run_id=parent['run']['runId'],job_name=parent['job']['name'],job_namespace=parent['job']['namespace'])
try:
    client=OpenLineageClient()
    for event in processor.parse().events():
        for subject in [event.job,event.run,*event.inputs,*event.outputs]:
            for key in list(subject.facets):
                if key.lower() in ('sql','sourcecode','sourcecodelocation'):del subject.facets[key]
        client.emit(event)
except Exception:
    logging.error('Model lineage unavailable; native artifacts retained for official replay')
