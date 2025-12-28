// Switch to weather_db database
db = db.getSiblingDB('weather_db');

print('Creating weather_db database and collections...');

// Collection 1: Latest Weather
db.createCollection('latest_weather');
print('Created collection: latest_weather');

// Index on city
db.latest_weather.createIndex(
  { "city": 1 }
);
print('Created index: city');

// Index on updated_at (descending for latest first)
db.latest_weather.createIndex(
  { "updated_at": -1 }
);
print('Created index: updated_at');

// TTL index: Auto-delete records after 30 days
db.latest_weather.createIndex(
  { "updated_at": 1 }, 
  { expireAfterSeconds: 2592000 }  // 30 days
);
print('Created TTL index: updated_at (30 days)');

// Collection 2: Weather Aggregates
db.createCollection('weather_aggregates');
print('Created collection: weather_aggregates');

// Compound index on city and window_start
db.weather_aggregates.createIndex(
  { "city": 1, "window_start": 1 }
);
print('Created compound index: city + window_start');

// TTL index: Auto-delete aggregates after 7 days
db.weather_aggregates.createIndex(
  { "window_end": 1 }, 
  { expireAfterSeconds: 604800 }  // 7 days
);
print('Created TTL index: window_end (7 days)');

// Collection 3: Weather Alerts
db.createCollection('weather_alerts');
print('Created collection: weather_alerts');

// Index on city
db.weather_alerts.createIndex(
  { "city": 1 }
);
print('Created index: city');

// Index on detected_at (descending)
db.weather_alerts.createIndex(
  { "detected_at": -1 }
);
print('Created index: detected_at');

// Compound index on resolved and detected_at
db.weather_alerts.createIndex(
  { "resolved": 1, "detected_at": -1 }
);
print('Created compound index: resolved + detected_at');

// Collection 4: Dead Letter Queue (DLQ)
db.createCollection('weather_dlq');
print('Created collection: weather_dlq');

// Index on error_time (descending)
db.weather_dlq.createIndex(
  { "error_time": -1 }
);
print('Created index: error_time');

// Index on error_reason
db.weather_dlq.createIndex(
  { "error_reason": 1 }
);
print('Created index: error_reason');

// TTL index: Auto-delete DLQ records after 90 days
db.weather_dlq.createIndex(
  { "error_time": 1 }, 
  { expireAfterSeconds: 7776000 }  // 90 days
);
print('Created TTL index: error_time (90 days)');

print('Database initialization complete!');