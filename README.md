# Papiya Ghosh | Data Engineering Portfolio

Data engineer with **7+ years of experience** building and operating production pipelines for government and telecom reporting. My work covers cloud data integration, lakehouse and warehouse migrations, data quality, and production recovery.

[View the portfolio website](https://papiyaghosh0497.github.io/data-engineering-portfolio/)

## Selected work

| Project | Contribution | Outcome |
| --- | --- | --- |
| Government reporting on Microsoft Fabric | Ingested paginated REST APIs, Amazon Redshift, and files. Used PySpark and Delta Lake to standardize nested data and deduplicate records. | Curated warehouse views and Power BI datasets supported scheduled government reporting. |
| Telecom ETL and warehouse migration | Supported source-to-target mapping and reconciliation. Optimized DataStage and PySpark jobs and added logging and recovery controls. | Validated datasets supported enterprise BI. Production jobs were monitored against SLA targets. |
| Beneficiary reporting | Contributed to integrating four source databases for the PMFCT dashboard. | The dashboard gave stakeholders a single view for beneficiary monitoring. |

At Trigyn Technologies, I delivered **30 data engineering, analytics, reporting, and automation projects**. My previous roles at Tata Consultancy Services and Virtusa focused on enterprise ETL, migrations, and production support.

## Runnable project

[Incremental Document Reporting Pipeline](projects/incremental-document-reporting/README.md)

The sample uses Python, SQL, and synthetic JSON to show how to validate a batch, resolve duplicate revisions, apply a late correction, and retry the same batch safely. It writes load counts to an audit table and exposes a reporting view. The project README explains how to apply the design with PySpark and Delta Lake in Microsoft Fabric.

```bash
cd projects/incremental-document-reporting
python pipeline.py demo
python -m unittest discover -s tests -v
```

The sample runs with Python 3.10+ and SQLite 3.25+. In the demo, replaying the correction makes **zero inserts and zero updates** to the reporting table.

## Portfolio website

The [website source](docs/) contains the case studies, a Microsoft Fabric architecture diagram, and an interactive version of the incremental load demo.

To preview the site from the repository root, run `python -m http.server 8000 --directory docs` and open [localhost:8000](http://localhost:8000).

For GitHub Pages, open **Settings → Pages**, choose **Deploy from a branch**, then select **main** and **/docs**. GitHub shows the published URL in Pages settings after deployment.

[GitHub Pages publishing documentation](https://docs.github.com/en/pages/getting-started-with-github-pages/configuring-a-publishing-source-for-your-github-pages-site)
