Compatibility update: the driver now builds and passes its automated end-to-end tests with **Metabase v0.66.1.1** (previously v0.65.10).

What broke: Metabase 0.66 passes native queries to SQL drivers in a new shape (MBQL 5). The driver read the SQL only from the old shape, so it stopped re-reading DynamoDB tables before a query — new items did not appear until the next database sync. Fixed: the driver reads the SQL from both shapes. No feature changes.

**Install:** download `dynamodb.metabase-driver.jar` below, put it in Metabase's `plugins/` directory (replacing the old jar), restart Metabase. Setup details are in the [README](https://github.com/korolserhii/metabase-dynamodb-driver#readme).
