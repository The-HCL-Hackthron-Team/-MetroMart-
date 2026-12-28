# Member 1: Storage, S3 Data Lake and Security
- docs/ : report (PDF)
- scripts/ : local simulation (orders sample only)
- iam_policies/ : draft policies, not tested on AWS. Replace BUCKET and KEY_ARN. Glue and Athena permissions not included.
- metromart-datalake/ : synthetic output from the simulation
- evidence/ : test output
- HANDOFF.md : paths for Members 2 and 3

Run from this folder: python scripts/local_datalake.py
(This rebuilds metromart-datalake/.)
