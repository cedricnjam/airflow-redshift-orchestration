CREATE TABLE IF NOT EXISTS staging_events (
    artist VARCHAR(512), auth VARCHAR, firstname VARCHAR(50), gender CHAR(1),
    iteminsession INTEGER, lastname VARCHAR(50), length FLOAT, level VARCHAR,
    location VARCHAR(512), method VARCHAR, page VARCHAR, registration FLOAT,
    sessionid INTEGER, song VARCHAR(512), status INTEGER, ts BIGINT,
    useragent VARCHAR(1024), userid INTEGER
);

CREATE TABLE IF NOT EXISTS staging_songs (
    num_songs INTEGER, artist_id VARCHAR, artist_latitude FLOAT, artist_longitude FLOAT,
    artist_location VARCHAR(512), artist_name VARCHAR(512), song_id VARCHAR,
    title VARCHAR(512), duration FLOAT, year INTEGER
);

CREATE TABLE IF NOT EXISTS songplays (
    songplay_id VARCHAR(32) PRIMARY KEY,
    start_time TIMESTAMP NOT NULL,
    user_id INTEGER NOT NULL,
    level VARCHAR,
    song_id VARCHAR,
    artist_id VARCHAR,
    session_id INTEGER,
    location VARCHAR(512),
    user_agent VARCHAR(1024)
);

CREATE TABLE IF NOT EXISTS users (
    user_id INTEGER PRIMARY KEY, first_name VARCHAR(50), last_name VARCHAR(50),
    gender CHAR(1), level VARCHAR
);

CREATE TABLE IF NOT EXISTS songs (
    song_id VARCHAR PRIMARY KEY, title VARCHAR(512), artist_id VARCHAR, year INTEGER, duration FLOAT
);

CREATE TABLE IF NOT EXISTS artists (
    artist_id VARCHAR PRIMARY KEY, name VARCHAR(512), location VARCHAR(512),
    latitude FLOAT, longitude FLOAT
);

CREATE TABLE IF NOT EXISTS time (
    start_time TIMESTAMP PRIMARY KEY, hour INTEGER, day INTEGER, week INTEGER,
    month INTEGER, year INTEGER, weekday INTEGER
);
