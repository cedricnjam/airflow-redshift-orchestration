"""ELT statements executed inside Redshift."""

SONGPLAY_INSERT = """
INSERT INTO songplays (songplay_id, start_time, user_id, level, song_id, artist_id, session_id, location, user_agent)
SELECT md5(e.sessionid::varchar || '-' || e.userid::varchar || '-' || e.ts::varchar),
       e.start_time, e.userid, e.level, s.song_id, s.artist_id, e.sessionid, e.location, e.useragent
FROM (
    SELECT TIMESTAMP 'epoch' + ts / 1000 * INTERVAL '1 second' AS start_time, *
    FROM staging_events WHERE page = 'NextSong' AND userid IS NOT NULL
) e
LEFT JOIN staging_songs s
  ON e.song = s.title AND e.artist = s.artist_name AND ABS(e.length - s.duration) < 1
WHERE md5(e.sessionid::varchar || '-' || e.userid::varchar || '-' || e.ts::varchar)
      NOT IN (SELECT songplay_id FROM songplays)
"""

USER_INSERT = """
INSERT INTO users (user_id, first_name, last_name, gender, level)
SELECT userid, firstname, lastname, gender, level
FROM (
    SELECT userid, firstname, lastname, gender, level,
           ROW_NUMBER() OVER (PARTITION BY userid ORDER BY ts DESC) AS rn
    FROM staging_events WHERE page = 'NextSong' AND userid IS NOT NULL
) WHERE rn = 1
"""

SONG_INSERT = """
INSERT INTO songs (song_id, title, artist_id, year, duration)
SELECT DISTINCT song_id, title, artist_id, year, duration FROM staging_songs WHERE song_id IS NOT NULL
"""

ARTIST_INSERT = """
INSERT INTO artists (artist_id, name, location, latitude, longitude)
SELECT artist_id, artist_name, artist_location, artist_latitude, artist_longitude
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY artist_id ORDER BY song_id) AS rn
    FROM staging_songs WHERE artist_id IS NOT NULL
) WHERE rn = 1
"""

TIME_INSERT = """
INSERT INTO time (start_time, hour, day, week, month, year, weekday)
SELECT DISTINCT start_time, EXTRACT(hour FROM start_time), EXTRACT(day FROM start_time),
       EXTRACT(week FROM start_time), EXTRACT(month FROM start_time),
       EXTRACT(year FROM start_time), EXTRACT(dow FROM start_time)
FROM songplays
"""

# Staging holds a single day of events, so the users dimension is upserted rather than rebuilt.
USER_PRE_DELETE = """
DELETE FROM users WHERE user_id IN (
    SELECT DISTINCT userid FROM staging_events WHERE page = 'NextSong' AND userid IS NOT NULL
)
"""
