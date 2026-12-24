-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

ALTER TABLE actor_labels VALIDATE CONSTRAINT actor_labels_source_check;
