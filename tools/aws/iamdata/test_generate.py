"""Offline unit tests for the AWS IAM data generator."""

from __future__ import annotations

import csv
import hashlib
import json
import os
import shutil
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import generate  # noqa: E402


class GeneratorHelperTests(unittest.TestCase):
    def test_render_json_sorts_keys(self):
        rendered = generate.render_json({"b": 1, "a": {"y": 2, "x": 3}})
        self.assertEqual(rendered, '{\n  "a": {\n    "x": 3,\n    "y": 2\n  },\n  "b": 1\n}\n')

    def test_load_json_checked_rejects_unsorted_and_duplicate_keys(self):
        with tempfile.TemporaryDirectory() as tmp:
            d = Path(tmp)
            good = d / "good.json"
            good.write_text('{"a": 1, "b": 2}\n', encoding="utf-8")
            self.assertEqual(generate.load_json_checked(good), {"a": 1, "b": 2})

            unsorted = d / "unsorted.json"
            unsorted.write_text('{"b": 1, "a": 2}\n', encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "not sorted"):
                generate.load_json_checked(unsorted)

            duplicate = d / "duplicate.json"
            duplicate.write_text('{"a": 1, "a": 2}\n', encoding="utf-8")
            with self.assertRaises(ValueError):
                generate.load_json_checked(duplicate)

    def test_identifier_matching_rules(self):
        self.assertEqual(generate.identifier_stem("ParameterNameWithoutLeadingSlash"), "parameter")
        self.assertEqual(generate.identifier_stem("RoleNameWithPath"), "role")
        self.assertEqual(generate.identifier_stem("BucketName"), "bucket")

        leaves = [
            {"path": "Bucket", "name": "Bucket", "shapeName": "BucketName", "type": "string", "pattern": "", "enum": []},
            {"path": "Key", "name": "Key", "shapeName": "ObjectKey", "type": "string", "pattern": "", "enum": []},
            {"path": "ObjectLockMode", "name": "ObjectLockMode", "shapeName": "ObjectLockMode", "type": "string", "pattern": "", "enum": []},
        ]
        self.assertEqual(generate.variable_candidates("BucketName", "object", leaves)[0]["path"], "Bucket")
        self.assertEqual(generate.variable_candidates("ObjectName", "object", leaves)[0]["path"], "Key")

        leaves = [
            {"path": "TableName", "name": "TableName", "shapeName": "TableArn", "type": "string", "pattern": "arn:aws:.*|.*", "enum": []},
            {"path": "VolumeSize", "name": "VolumeSize", "shapeName": "Integer", "type": "integer", "pattern": "", "enum": []},
            {"path": "QueueUrl", "name": "QueueUrl", "shapeName": "QueueUrl", "type": "string", "pattern": "", "enum": []},
            {"path": "Placement.GroupId", "name": "GroupId", "shapeName": "PlacementGroupId", "type": "string", "pattern": "", "enum": []},
            {"path": "Placement.GroupName", "name": "GroupName", "shapeName": "PlacementGroupName", "type": "string", "pattern": "", "enum": []},
            {"path": "KeyName", "name": "KeyName", "shapeName": "KeyPairName", "type": "string", "pattern": "", "enum": []},
            {"path": "KeyPairId", "name": "KeyPairId", "shapeName": "KeyPairId", "type": "string", "pattern": "", "enum": []},
            {"path": "name", "name": "name", "shapeName": "Name", "type": "string", "pattern": "", "enum": []},
        ]
        self.assertEqual(generate.variable_candidates("TableName", "table", leaves)[0]["path"], "TableName")
        self.assertIsNone(generate.variable_candidates("VolumeId", "volume", leaves)[0])
        self.assertEqual(generate.variable_candidates("QueueName", "queue", leaves)[0]["path"], "QueueUrl")
        self.assertEqual(
            generate.variable_candidates("PlacementGroupName", "placement-group", leaves)[0]["path"],
            "Placement.GroupName",
        )
        self.assertEqual(generate.variable_candidates("KeyPairName", "key-pair", leaves)[0]["path"], "KeyName")
        self.assertEqual(
            generate.variable_candidates("StateMachineName", "statemachine", leaves)[0]["path"],
            "name",
        )

    def test_passed_role_member_and_principal_mapping(self):
        flow_logs_role = {
            "type": "string",
            "path": "DeliverLogsPermissionArn",
            "name": "DeliverLogsPermissionArn",
            "documentation": "The ARN of the IAM role that allows Amazon EC2 to publish flow logs.",
        }
        cross_account = {
            "type": "string",
            "path": "DeliverCrossAccountRole",
            "name": "DeliverCrossAccountRole",
            "documentation": "The ARN of the IAM role that allows flow logs across accounts.",
        }
        self.assertEqual(generate.passed_role_kind("ec2", "CreateFlowLogs", flow_logs_role), "role")
        self.assertIsNone(generate.passed_role_kind("ec2", "CreateFlowLogs", cross_account))
        self.assertEqual(
            generate.passed_role_kind(
                "iam", "AddRoleToInstanceProfile",
                {"type": "string", "path": "InstanceProfileName", "name": "InstanceProfileName", "documentation": ""},
            ),
            None,
        )
        self.assertEqual(
            generate.passed_role_kind(
                "ec2", "RunInstances",
                {"type": "string", "path": "IamInstanceProfile.Arn", "name": "Arn", "documentation": ""},
            ),
            "instanceProfile",
        )
        self.assertEqual(
            generate.passed_role_kind(
                "ecs", "RunTask",
                {"type": "string", "path": "taskDefinition", "name": "taskDefinition", "documentation": ""},
            ),
            "taskDefinition",
        )
        self.assertEqual(
            generate.passed_to_for_member("ec2", "CreateFlowLogs", "DeliverLogsPermissionArn",
                                          ["vpc-flow-logs.amazonaws.com"]),
            "vpc-flow-logs.amazonaws.com",
        )
        self.assertEqual(
            generate.passed_to_for_member("ecs", "CreateService", "taskDefinition",
                                          ["ecs.amazonaws.com", "ecs-tasks.amazonaws.com"]),
            "ecs-tasks.amazonaws.com",
        )
        self.assertEqual(
            generate.passed_to_for_member("ecs", "CreateService", "role",
                                          ["ecs.amazonaws.com", "ecs-tasks.amazonaws.com"]),
            "ecs.amazonaws.com",
        )
        self.assertEqual(
            generate.passed_to_for_member("ecs", "RunTask", "overrides.executionRoleArn",
                                          ["ecs.amazonaws.com", "ecs-tasks.amazonaws.com"]),
            "ecs-tasks.amazonaws.com",
        )
        self.assertEqual(
            generate.passed_to_for_member("elasticmapreduce", "RunJobFlow", "JobFlowRole",
                                          ["application-autoscaling.amazonaws.com",
                                           "ec2.amazonaws.com", "elasticmapreduce.amazonaws.com"]),
            "ec2.amazonaws.com",
        )

    def test_global_condition_key_flags(self):
        self.assertTrue(generate.derive_global_key_flags(
            "This key is always included in the request context."
        ).get("always"))
        self.assertNotIn("always", generate.derive_global_key_flags(
            "This key is not always included in the request context."
        ))
        resource_account = generate.derive_global_key_flags(
            "This key is always included in the request context for most service actions. "
            "The following actions don't support this key:"
        )
        self.assertNotIn("always", resource_account)
        username = generate.derive_global_key_flags(
            "This key is always included in the request context for IAM users. "
            "Anonymous requests and requests that are made using the AWS account root user or IAM roles "
            "do not include this key."
        )
        self.assertNotIn("always", username)
        self.assertFalse(username.get("anonymous"))
        self.assertTrue(generate.derive_global_key_flags(
            "This key is included in the request context for all requests, including anonymous requests."
        ).get("anonymous"))

    def test_parse_global_condition_keys_counts_and_normalizes(self):
        entries = []
        all_keys = sorted(generate.REQUIRED_GLOBAL_KEYS)
        filler = 0
        while len(all_keys) < generate.MIN_GLOBAL_KEYS + 5:
            all_keys.append(f"aws:Filler{ filler }")
            filler += 1
        for i, key in enumerate(all_keys):
            availability = "This key is always included in the request context."
            if key == "aws:ResourceAccount":
                availability = ("This key is always included in the request context for most service actions. "
                                "The following actions don't support this key:")
            elif key == "aws:username":
                availability = ("This key is always included in the request context for IAM users. "
                                "Anonymous requests do not include this key.")
            entries.append(
                f'<h3 id="condition-keys-k{i}">{key}</h3>'
                f'<p><b>Availability</b> &ndash; {availability}</p>'
                '<p><b>Data type</b> &ndash; String</p>'
                '<p><b>Value type</b> &ndash; Single-valued</p>'
            )
        entries.append(
            '<h3 id="condition-keys-principaltag">aws:PrincipalTag/tag-key</h3>'
            '<p><b>Availability</b> &ndash; This key is included in the request context. '
            'Anonymous requests do not include this key.</p>'
            '<p><b>Data type</b> &ndash; String</p>'
            '<p><b>Value type</b> &ndash; Single-valued</p>'
        )
        page = '<h2 id="condition-keys-section">Properties of the principal</h2>' + "".join(entries)
        keys = generate.parse_global_condition_keys(page)
        self.assertIn("aws:PrincipalTag/${TagKey}", keys)
        self.assertNotIn("always", keys["aws:ResourceAccount"])
        self.assertNotIn("always", keys["aws:username"])
        self.assertFalse(keys["aws:username"]["anonymous"])
        self.assertTrue(keys["aws:CurrentTime"]["always"])

    def test_source_dir_missing_files_are_fatal(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp)
            (src / "index.json").write_text("[]\n", encoding="utf-8")
            self.assertEqual(generate.read_source_file(src, "index.json"), "[]\n")
            with self.assertRaises(SystemExit):
                generate.read_source_file(src, "sqs.json")
            with self.assertRaises(SystemExit):
                generate.load_service_reference("sqs", src)

    def test_botocore_provenance_and_cache_verification(self):
        pinned = generate.pinned_botocore_provenance()
        self.assertEqual(pinned["botocoreVersion"], generate.BOTOCORE_VERSION)
        self.assertEqual(pinned["botocoreSource"], "pinned-wheel")
        self.assertEqual(pinned["botocoreWheelSha256"], generate.BOTOCORE_WHEEL_SHA256)

        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp) / "data"
            model_dir = data_dir / "sqs" / "2012-11-05"
            model_dir.mkdir(parents=True)
            (model_dir / "service-2.json").write_text('{"metadata":{}}\n', encoding="utf-8")
            local = generate.local_botocore_provenance(data_dir)
            self.assertEqual(local["botocoreSource"], "local-dir")
            self.assertNotEqual(local["botocoreVersion"], generate.BOTOCORE_VERSION)
            self.assertNotIn("botocoreWheelSha256", local)
            self.assertEqual(len(local["botocoreFingerprint"]), 64)
            self.assertEqual(generate.botocore_provenance(data_dir, str(data_dir)), local)
            self.assertEqual(generate.botocore_provenance(data_dir, None), pinned)
            self.assertEqual(generate.Botocore(data_dir, local).provenance, local)

            cache = Path(tmp) / "cache"
            cache.mkdir()
            marker = generate.cache_marker_payload()
            target = cache / f"botocore-{generate.BOTOCORE_VERSION}"
            wheel = cache / "fake.whl"
            with zipfile.ZipFile(wheel, "w") as zf:
                zf.writestr("botocore/data/sqs/2012-11-05/service-2.json", '{"operations":{}}\n')
            generate.extract_wheel_atomic(wheel, target, marker)
            self.assertTrue(generate.cache_is_verified(target))
            (target / generate.BOTOCORE_CACHE_MARKER).write_text('{"version":"wrong"}\n', encoding="utf-8")
            self.assertFalse(generate.cache_is_verified(target))
            generate.extract_wheel_atomic(wheel, target, marker)
            self.assertTrue(generate.cache_is_verified(target))

            with mock.patch.dict(os.environ, {"JAISCLOUD_IAMDATA_CACHE": str(cache)}):
                self.assertEqual(generate.find_botocore_data_dir(None), target)

    def test_write_tables_validates_before_replacing_outputs(self):
        tables = {}
        for name in generate.TABLE_FILES:
            tables[name] = json.loads((generate.OUTPUT_DIR / name).read_text(encoding="utf-8"))
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "tables"
            shutil.copytree(generate.OUTPUT_DIR, out)
            before = {p.name: p.read_bytes() for p in out.glob("*.json")}
            bad = json.loads(json.dumps(tables))
            bad["iam-service-namespaces.json"]["serviceNamespaces"] = list(
                reversed(bad["iam-service-namespaces.json"]["serviceNamespaces"])
            )
            with self.assertRaisesRegex(ValueError, "failed validation"):
                generate.write_tables(bad, out)
            after = {p.name: p.read_bytes() for p in out.glob("*.json")}
            self.assertEqual(before, after)
            self.assertEqual(list(Path(tmp).glob("tables.stage-*")), [])

    def test_derive_returned_only_fields_from_botocore_documentation(self):
        model = {
            "operations": {
                "GetThing": {"output": {"shape": "GetThingOutput"}},
            },
            "shapes": {
                "GetThingOutput": {
                    "type": "structure",
                    "members": {
                        "Tags": {"shape": "TagsMap"},
                        "Other": {"shape": "String"},
                        "Hidden": {"shape": "String", "location": "header", "locationName": "x-hidden"},
                    },
                },
                "TagsMap": {"type": "map", "value": {"shape": "String"}},
                "String": {"type": "string"},
            },
        }
        # Attach documentation as botocore models do.
        model["shapes"]["GetThingOutput"]["members"]["Tags"]["documentation"] = (
            "The tags. Lambda returns tag data only if you have explicit allow permissions for lambda:ListTags."
        )
        model["shapes"]["GetThingOutput"]["members"]["Hidden"]["documentation"] = (
            "This header is only returned if the requester has the svc:ViewHidden permission."
        )
        model["shapes"]["GetThingOutput"]["members"]["Other"]["documentation"] = (
            "This field is returned only when the request included a filter."
        )
        leaves = generate.operation_output_leaves(model, "GetThing")
        fields = generate.derive_returned_only_fields(
            ["lambda:GetThing", "lambda:ListTags", "svc:ViewHidden"],
            "lambda:GetThing",
            leaves,
            "lambda",
            "GetThing",
        )
        by_key = {(f["path"], f["in"], f["action"]): f for f in fields}
        if ("Tags", "body", "lambda:ListTags") not in by_key:
            self.fail(f"missing Tags returnedOnlyIf field: {fields}")
        self.assertEqual(by_key[("Tags", "body", "lambda:ListTags")]["wireName"], "Tags")
        self.assertEqual(by_key[("Tags", "body", "lambda:ListTags")]["source"], "aws-service-reference+botocore-documentation")
        self.assertIn("lambda:ListTags", by_key[("Tags", "body", "lambda:ListTags")]["evidence"])
        self.assertIn(("Hidden", "header", "svc:ViewHidden"), by_key)
        self.assertEqual(by_key[("Hidden", "header", "svc:ViewHidden")]["wireName"], "x-hidden")
        self.assertFalse(any(f["path"] == "Other" for f in fields))
        # An action not published on the operation is not derived.
        self.assertFalse(any(f["action"] == "svc:ViewHidden" for f in generate.derive_returned_only_fields(
            ["lambda:GetThing", "lambda:ListTags"], "lambda:GetThing", leaves, "lambda", "GetThing"
        )))

    def test_returned_only_if_path_and_field_validation(self):
        valid = [
            "Tags",
            "Configuration.Tags",
            "SecretValues[].SecretString",
            "Map.*.Field",
            "Map.*",
            "Map[].Nested.*.Field",
        ]
        invalid = [
            "",
            " Tags",
            "Tags.",
            ".Tags",
            "Tags..Key",
            "Tags[",
            "Tags[]x",
            "Tags.**",
            "Tags.*[]",
            "[]",
        ]
        for path in valid:
            self.assertTrue(generate.valid_response_path(path), path)
        for path in invalid:
            self.assertFalse(generate.valid_response_path(path), path)
        self.assertTrue(generate.response_path_has_wildcard("SecretValues[].SecretString"))
        self.assertTrue(generate.response_path_has_wildcard("Map.*.Field"))
        self.assertFalse(generate.response_path_has_wildcard("Configuration.Tags"))

        base = {
            "path": "SecretValues[].SecretString",
            "in": "body",
            "wireName": "SecretString",
            "action": "secretsmanager:GetSecretValue",
            "source": "service-specific",
            "evidence": "x",
        }
        errors = generate.validate_returned_only_field(base, "test")
        self.assertTrue(any("requires resourcePath" in e for e in errors), errors)
        good = dict(base, resourcePath="ARN")
        self.assertEqual(generate.validate_returned_only_field(good, "test"), [])
        for bad in [
            dict(good, path="SecretValues..SecretString"),
            dict(good, resourcePath="ARN[]"),
            {**good, "in": "header", "wireName": "bad header"},
            dict(good, wireName="bad name"),
            dict(good, action="not-an-action"),
            dict(good, source="unknown"),
        ]:
            self.assertTrue(generate.validate_returned_only_field(bad, "test"), bad)

    def test_returned_only_if_table_has_representative_provenance(self):
        doc = json.loads((generate.OUTPUT_DIR / "iam-returned-only-if.json").read_text(encoding="utf-8"))
        ops = doc["operations"]
        def fields(key):
            return {(f["path"], f["in"], f["action"]): f for f in ops[key]["fields"]}
        lambda_fields = fields("lambda:GetFunction")
        self.assertIn(("Tags", "body", "lambda:ListTags"), lambda_fields)
        self.assertIn(("Configuration.Tags", "body", "lambda:ListTags"), lambda_fields)
        self.assertEqual(lambda_fields[("Tags", "body", "lambda:ListTags")]["source"],
                         "aws-service-reference+botocore-documentation")
        self.assertIn(("Tags", "body", "lambda:ListTags"),
                      fields("lambda:GetFunctionConfiguration"))
        for op in ("s3:GetObject", "s3:HeadObject"):
            sf = fields(op)
            self.assertIn(("ObjectLockMode", "header", "s3:GetObjectRetention"), sf)
            self.assertEqual(sf[("ObjectLockMode", "header", "s3:GetObjectRetention")]["wireName"],
                             "x-amz-object-lock-mode")
            self.assertIn(("ObjectLockRetainUntilDate", "header", "s3:GetObjectRetention"), sf)
            self.assertIn(("ObjectLockLegalHoldStatus", "header", "s3:GetObjectLegalHold"), sf)
            self.assertIn(("TagCount", "header", "s3:GetObjectTagging"), sf)
            self.assertFalse(any(path.startswith("ObjectLockEventHold") for path, _, _ in sf))
        sm = fields("secretsmanager:BatchGetSecretValue")
        self.assertIn(("SecretValues[].SecretString", "body", "secretsmanager:GetSecretValue"), sm)
        self.assertEqual(sm[("SecretValues[].SecretString", "body", "secretsmanager:GetSecretValue")]["resourcePath"], "ARN")
        # IAM ListPolicyVersions never returns Document and must not carry a
        # returnedOnlyIf entry for it.
        self.assertNotIn("iam:ListPolicyVersions", ops)
        self.assertFalse(any(f["path"] == "Versions[].Document"
                             for entry in ops.values() for f in entry["fields"]))
        for key, entry in ops.items():
            self.assertTrue(entry["fields"], key)
            for field in entry["fields"]:
                self.assertTrue(field["source"], key)
                self.assertTrue(field["evidence"], key)

    def test_wire_service_mapping_covers_inventory(self):
        with generate.INVENTORY_PATH.open(encoding="utf-8") as f:
            inventory = list(csv.DictReader(f))
        inventory_services = sorted({row["service"] for row in inventory})
        self.assertEqual(sorted(generate.WIRE_SERVICES), inventory_services)


class OfflineValidationTests(unittest.TestCase):
    def test_checked_in_tables_pass_offline_validation(self):
        self.assertEqual(generate.validate_offline(generate.OUTPUT_DIR), [])

    def test_offline_validation_detects_checksum_drift(self):
        with tempfile.TemporaryDirectory() as tmp:
            copy_dir = Path(tmp) / "data"
            shutil.copytree(generate.OUTPUT_DIR, copy_dir)
            path = copy_dir / "iam-service-namespaces.json"
            path.write_text(path.read_text(encoding="utf-8") + " ", encoding="utf-8")
            errors = generate.validate_offline(copy_dir)
            self.assertTrue(any("checksum mismatch" in e for e in errors), errors)

    def test_offline_validation_detects_coverage_gap(self):
        with tempfile.TemporaryDirectory() as tmp:
            copy_dir = Path(tmp) / "data"
            shutil.copytree(generate.OUTPUT_DIR, copy_dir)
            path = copy_dir / "iam-request-resources.json"
            doc = json.loads(path.read_text(encoding="utf-8"))
            doc["operations"].pop("sqs:SendMessage")
            path.write_text(generate.render_json(doc), encoding="utf-8")
            manifest_path = copy_dir / generate.CHECKSUM_FILE
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            manifest["files"][path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
            manifest_path.write_text(generate.render_json(manifest), encoding="utf-8")
            errors = generate.validate_offline(copy_dir)
            self.assertTrue(any("sqs:SendMessage" in e for e in errors), errors)

    def test_offline_validation_detects_returned_only_errors(self):
        with tempfile.TemporaryDirectory() as tmp:
            copy_dir = Path(tmp) / "data"
            shutil.copytree(generate.OUTPUT_DIR, copy_dir)
            path = copy_dir / "iam-returned-only-if.json"
            doc = json.loads(path.read_text(encoding="utf-8"))
            fields = doc["operations"]["lambda:GetFunction"]["fields"]
            fields[0]["source"] = "made-up"
            path.write_text(generate.render_json(doc), encoding="utf-8")
            manifest_path = copy_dir / generate.CHECKSUM_FILE
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            manifest["files"][path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
            manifest_path.write_text(generate.render_json(manifest), encoding="utf-8")
            errors = generate.validate_offline(copy_dir)
            self.assertTrue(any("iam-returned-only-if.json" in e and "invalid source" in e for e in errors), errors)

        with tempfile.TemporaryDirectory() as tmp:
            copy_dir = Path(tmp) / "data"
            shutil.copytree(generate.OUTPUT_DIR, copy_dir)
            path = copy_dir / "iam-returned-only-if.json"
            doc = json.loads(path.read_text(encoding="utf-8"))
            fields = doc["operations"]["lambda:GetFunction"]["fields"]
            fields.reverse()
            path.write_text(generate.render_json(doc), encoding="utf-8")
            manifest_path = copy_dir / generate.CHECKSUM_FILE
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            manifest["files"][path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
            manifest_path.write_text(generate.render_json(manifest), encoding="utf-8")
            errors = generate.validate_offline(copy_dir)
            self.assertTrue(any("iam-returned-only-if.json" in e and "not sorted" in e for e in errors), errors)

        for mutate, want in [
            (lambda f: f.update(path="SecretValues..SecretString"), "invalid field path"),
            (lambda f: f.update(resourcePath="ARN[]"), "resourcePath"),
            (lambda f: f.pop("resourcePath", None), "requires resourcePath"),
            (lambda f: f.update(action="secretsmanager:NoSuchAction"), "known authorized action"),
            (lambda f: f.update(wireName="bad name"), "body wireName"),
        ]:
            with tempfile.TemporaryDirectory() as tmp:
                copy_dir = Path(tmp) / "data"
                shutil.copytree(generate.OUTPUT_DIR, copy_dir)
                path = copy_dir / "iam-returned-only-if.json"
                doc = json.loads(path.read_text(encoding="utf-8"))
                field = doc["operations"]["secretsmanager:BatchGetSecretValue"]["fields"][0]
                mutate(field)
                path.write_text(generate.render_json(doc), encoding="utf-8")
                manifest_path = copy_dir / generate.CHECKSUM_FILE
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                manifest["files"][path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
                manifest_path.write_text(generate.render_json(manifest), encoding="utf-8")
                errors = generate.validate_offline(copy_dir)
                self.assertTrue(any("iam-returned-only-if.json" in e and want in e for e in errors), (want, errors))

    def test_checksum_manifest_lists_all_tables(self):
        manifest = json.loads((generate.OUTPUT_DIR / generate.CHECKSUM_FILE).read_text(encoding="utf-8"))
        self.assertEqual(manifest["algorithm"], "sha256")
        self.assertEqual(sorted(manifest["files"]), sorted(generate.TABLE_FILES))


if __name__ == "__main__":
    unittest.main()
