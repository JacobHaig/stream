-- One row per player, kept up to date from a feed of game events. A
-- column with a rule in ON UPDATE SET does not simply take the event's
-- value when an event updates a player:
--
--   joined: keeps the value of the player's first event;
--   best:   the highest score so far;
--   games:  counts the events;
--   email:  an event without an email keeps the one the player has.
--
-- name has no rule, so it takes the event's value, as in any AUTO CDC
-- table. target.c is the row before the event; source.c is the event.
CREATE OR REFRESH STREAMING TABLE players;

CREATE FLOW players_cdc AS AUTO CDC INTO players
FROM STREAM read_files('landing/', format => 'json')
KEYS (id)
APPLY AS DELETE WHEN op = 'delete'
SEQUENCE BY seq
COLUMNS * EXCEPT (op, seq)
ON UPDATE SET
  joined = target.joined,
  best = GREATEST(target.best, source.best),
  games = target.games + source.games,
  email = COALESCE(source.email, target.email);
