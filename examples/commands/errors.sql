-- Records with decoding or transform errors
SELECT _partition, _offset, _timestamp, _decode_error FROM ${1:table} WHERE _decode_error IS NOT NULL
ORDER BY _timestamp DESC LIMIT ${2:int=20};
