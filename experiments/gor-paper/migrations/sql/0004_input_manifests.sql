-- Isolated candidate only. No migration of operational data or grant changes.
CREATE TABLE input_manifests (
 publication_key TEXT PRIMARY KEY CHECK(length(btrim(publication_key)) BETWEEN 1 AND 200),
 manifest_sha256 TEXT NOT NULL CHECK(manifest_sha256 ~ '^[0-9a-f]{64}$'),
 input_sha256 TEXT NOT NULL CHECK(input_sha256 ~ '^[0-9a-f]{64}$'),
 canonical_manifest TEXT NOT NULL CHECK(octet_length(canonical_manifest) <= 16777216),
 CHECK(manifest_sha256 = encode(sha256(convert_to(canonical_manifest,'UTF8')),'hex')),
 CHECK(canonical_manifest::jsonb->>'contract' = 'gor-frozen-input-manifest-v1'),
 CHECK(jsonb_typeof(canonical_manifest::jsonb) = 'object'),
 CHECK(canonical_manifest::jsonb ?& ARRAY['contract','canonical_input']),
 CHECK(jsonb_typeof(canonical_manifest::jsonb->'canonical_input') = 'string'),
 CHECK(input_sha256 = encode(sha256(convert_to(canonical_manifest::jsonb->>'canonical_input','UTF8')),'hex'))
);
CREATE TRIGGER input_manifests_append_only BEFORE UPDATE OR DELETE ON input_manifests
 FOR EACH ROW EXECUTE FUNCTION gor_forbid_mutation();
CREATE TRIGGER input_manifests_no_truncate BEFORE TRUNCATE ON input_manifests
 FOR EACH STATEMENT EXECUTE FUNCTION gor_forbid_mutation();
