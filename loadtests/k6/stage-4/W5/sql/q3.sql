-- Q3 one type of one tenant over all 7 days: the lookup the type-in-the-key design is good at. With hourkey the
-- type comes after the hour, so it is pruned per hour (168 ranges) instead of once. Params: table, tenant, type.
SELECT count() AS n, round(avg(value), 3) AS avg_value
FROM {table:Identifier}
WHERE tenant_id = {tenant:String} AND type = {type:String}
SETTINGS use_query_cache = 0
