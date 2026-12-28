# AEGIS Milestone 0

A local experiment showing how a recovered dataset can balance overall while assigning the wrong amounts to individual invoices. In the mixed V6/V5/V6 case, the gross total stayed at AED 1,050,525.00 and 999 of 1,000 invoices failed their own checks.

## Run on Windows

Open PowerShell in the repository root. The tested interpreter was 64-bit Python 3.13.7. The probe also declares support for Python 3.12. The pinned environment below was verified on 3.13.7.

```powershell
python --version
python -m venv .venv
& ./.venv/Scripts/python.exe -m pip install -r requirements.txt
& ./.venv/Scripts/python.exe -m pip check
```

The first setup needs access to a package index or a local wheel cache. The probe and tests run offline after installation. The next commands put temporary Iceberg data on the same drive as the repository for the current PowerShell session.

```powershell
$env:TMP = (New-Item -ItemType Directory -Path .venv/tmp -Force).FullName
$env:TEMP = $env:TMP
& ./.venv/Scripts/python.exe ./lab/iceberg_restore_probe.py
& ./.venv/Scripts/python.exe -m unittest discover -s tests -v
```

The probe prints five summary lines and cleans up its warehouse when it exits. The regression suite checks those lines and verifies the snapshots and data files on disk while its warehouse is open.

- [Project specification](PROJECT_SPEC.md) explains the method, code and limits.
- [Milestone completion report](docs/M0_COMPLETION.md) records the observed output and verification evidence.
- [Project status](PROJECT_STATUS.md) and [handoff](HANDOFF.md) record the milestone boundary.
