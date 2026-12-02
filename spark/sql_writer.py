"""
Writes micro-batches to SQL Server without duplicates.
Owner: M6

TODO (Day 1, 6 h): write_upsert(df, table, keys): inside foreachBatch, write the micro-batch to a staging table
over JDBC, run MERGE into the target (update if the key exists, else insert), clear staging.
Use config.settings.jdbc_url / jdbc_properties. Test with a hand-made DataFrame.
"""

def write_upsert(df, table, keys):
    raise NotImplementedError
