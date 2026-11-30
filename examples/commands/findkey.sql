-- Find records by a string key
SELECT * FROM ${1:table} WHERE _key ->> '$' = ${2:string}
ORDER BY _timestamp DESC LIMIT ${3:int=20};
