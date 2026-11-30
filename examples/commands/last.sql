-- Latest records by timestamp
SELECT * FROM ${1:table} ORDER BY _timestamp DESC LIMIT ${2:int=20};
