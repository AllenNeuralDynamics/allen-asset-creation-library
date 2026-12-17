# allen-asset-creation-library


[![License](https://img.shields.io/badge/license-MIT-brightgreen)](LICENSE)
![Code Style](https://img.shields.io/badge/code%20style-black-black)
[![semantic-release: angular](https://img.shields.io/badge/semantic--release-angular-e10079?logo=semantic-release)](https://github.com/semantic-release/semantic-release)
![Interrogate](https://img.shields.io/badge/interrogate-100.0%25-brightgreen)
![Coverage](https://img.shields.io/badge/coverage-100%25-brightgreen)
![Python](https://img.shields.io/badge/python->=3.10-blue?logo=python)

## Getting Started

When a Code Ocean pipeline finishes, its results stay with that run until something captures them. This library is the code that does the capturing: it saves the results to S3 as a Code Ocean data asset and registers that asset in the AIND metadata database (DocDB), so processed data can be found and reused like any other asset.

It is meant to run inside a small capsule that a pipeline selects as its post-run automation capsule. That is a setting on the pipeline (Pipeline Settings, Automation tab), not a step in the pipeline's own flow. When a run of the pipeline finishes, Code Ocean starts the selected capsule as a separate run and tells it which run to capture. AIND's [automation capsule](https://github.com/AllenNeuralDynamics/asset-creation-capsule) is that capsule, and it is little more than a call into this library. A pipeline maintainer selects it in that tab and gets capture and registration without writing any of their own.

Before capturing anything, the job checks that the run succeeded and that its results carry the metadata files an asset needs. The asset is named after the results' `data_description.json`, and the job stops if an asset of that name already exists.

### Usage

Install this package into the capsule that pipelines will select as their post-run automation capsule, and run the job:

```python
from allen_asset_creation_library.job import CaptureResultsJob, JobSettings

CaptureResultsJob(job_settings=JobSettings()).run_job()
```

`JobSettings` reads its values from environment variables. Code Ocean supplies `CO_SOURCE_COMPUTATION_ID` and `CO_SOURCE_EXIT_CODE` for the run that just finished. The capsule supplies a Code Ocean token (`CODEOCEAN_TOKEN` or `CUSTOM_KEY`) and `DESTINATION_BUCKET`, the S3 bucket to capture to. It also needs AWS credentials that can read that bucket and register assets in DocDB.

### Logging

The job logs to the [AIND logging standard](https://github.com/AllenNeuralDynamics/log-schema): one JSON line per step, written to the console and sent to the CloudWatch log group `aind/internal-logs`, the group the processing pipelines' capsules write to.

- Every line carries `process_name` and `source_computation_id`, the id of the pipeline or capsule run whose results are being captured.
- Once the job has read the results' `data_description.json`, every line also carries `acquisition_name` and `asset_name`. `acquisition_name` is the name of the asset the results were derived from when there is exactly one, and the name of the results themselves otherwise. `asset_name` is the name of the data asset being created.
- Three lines carry an `event_type`: `stage_start` when the capture begins, `stage_complete` when the asset has been registered, and `stage_failure`, with the traceback in `exc_info`, when the job fails.

`process_name` defaults to `automation-capsule`. Set the `PROCESS_NAME` environment variable to change it.

Sending to CloudWatch needs AWS credentials that can write to that log group. Without them the job still runs and logs to the console only.

### Local Development

- Create an environment and install by: 
`pip install -e . --group dev`
- For testing, run `coverage run -m unittest discover && coverage report`

### Level of Support
 - [x] Supported:
We are releasing this code to the public as a tool we expect others to use. 
Issues are welcomed, and we expect to address them promptly; pull requests 
will be vetted by our staff before inclusion.
