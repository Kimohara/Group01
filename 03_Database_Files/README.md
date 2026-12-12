# Database setup - University Library Analytics DW (MariaDB 10.4 on XAMPP)

## What you need
* XAMPP with MySQL/MariaDB started (XAMPP Control Panel → MySQL → Start)
* `C:\xampp\mysql\bin` on the PATH, so `mysql` works in PowerShell
* Python 3.10+ with `pip install -r requirements.txt` (pandas, openpyxl, pymysql, cryptography)

No changes to `my.ini` are needed.

## Create the warehouse (in this order)
Run these in PowerShell from this folder:

```powershell
mysql -u root -e "source 01_create_database.sql"          # library_staging and library_dw
mysql -u root -e "source 02_create_staging_tables.sql"    # staging tables + ETL log tables
mysql -u root -e "source 03_create_dimension_tables.sql"  # dimensions (the date table is filled here)
mysql -u root -e "source 04_create_fact_tables.sql"       # fact tables
mysql -u root -e "source 05_create_indexes.sql"           # indexes + OLAP views
```

Then load the data with the ETL (`04_ETL_Files`) and run `07_Security_Documentation\security_setup.sql`.

All scripts can be run again safely.

Or run everything at once from the project folder:

```powershell
powershell -ExecutionPolicy Bypass -File rebuild_all.ps1
```

## sample_data.sql
This file holds 15 example rows of every warehouse table, taken from the loaded warehouse. Use it only for a quick look without running the ETL:

```powershell
mysql -u root -e "source sample_data.sql"
```

The real data always comes from the ETL.
