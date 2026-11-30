-- Records from the last N minutes (default 15), newest first
SELECT * FROM ${1:table}
WHERE _timestamp >= unixepoch('now') * 1000 - ${2:int=15} * 60000
ORDER BY _timestamp DESC;
