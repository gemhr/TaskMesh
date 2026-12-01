-- name: InsertSmokeRecord :exec
INSERT INTO wp2_smoke_record (id, payload) VALUES (?, ?);

-- name: GetSmokeRecord :one
SELECT id, payload FROM wp2_smoke_record WHERE id = ?;
