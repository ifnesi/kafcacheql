-- Last records by partition offset
SELECT * FROM ${1:table} ORDER BY _offset DESC LIMIT ${2:int=20};
