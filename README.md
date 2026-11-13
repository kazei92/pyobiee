# Installation
```pip install pyobiee```

Dependencies (installed automatically): requests, zeep (SOAP client), pandas.
Requires Python 3.9 or later.

# General Information
pyobiee is a wrapper for OBIEE (Oracle Business Intelligence Enterprise Edition) SOAP.
Tested on OBIEE 12C.

# How to use
```
import pyobiee
dataframe = pyobiee.get_data(query_type, path_or_sql, wsdl, username, password, report_params=None, ignore_ssl=False)
```

Arguments:
1. query_type: string, possible values are 'sql' or 'report'
2. path_or_sql: string, depending on query_type either:
* a report path inside OBIEE catalog, example '\somefolder\somesubfolder\ReportName'
* a sql query, example 'SELECT * FROM dbo.SubjectArea.DataColumn'
3. wsdl:string, wsdl url of the web service, example: 'http://host:port/analytics-ws/saw.dll/wsdl/v7'
4. username: string, example 'IvanIvanovich'
5. password: string, example '28QSAfsqs'
6. report_params: dict, None by default; report prompts, applied to both the schema and data queries so prompted reports return matching columns
7. ignore_ssl: bool, False by default; disables SSL certificate verification (a security warning will be shown)


# Documentation
https://github.com/kazei92/pyobiee/wiki/

Links:
OBIEE Docs - https://docs.oracle.com/middleware/1221/biee/BIEIT/soa_overview.htm#BIEIT3171
