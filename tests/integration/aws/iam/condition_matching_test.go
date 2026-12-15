package iam_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	iamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSimulatorConditionMatchingPreservesCaseAndARNBoundaries(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)

	cases := []struct {
		name     string
		operator string
		pattern  string
		value    string
		want     string
	}{
		{"stringlike_exact_case", "StringLike", "home/Alice/*", "home/Alice/notes", "allowed"},
		{"stringlike_case_mismatch", "StringLike", "home/Alice/*", "home/alice/notes", "implicitDeny"},
		{"stringnotlike_matching_value", "StringNotLike", "home/Alice/*", "home/Alice/notes", "implicitDeny"},
		{"stringnotlike_case_mismatch", "StringNotLike", "home/Alice/*", "home/alice/notes", "allowed"},
		{"arnequals_match", "ArnEquals", "arn:aws:sns:*:*:Alerts", "arn:aws:sns:us-east-1:111122223333:Alerts", "allowed"},
		{"arnequals_case_mismatch", "ArnEquals", "arn:aws:sns:*:*:Alerts", "arn:aws:sns:us-east-1:111122223333:alerts", "implicitDeny"},
		{"arnlike_case_mismatch", "ArnLike", "arn:aws:sns:*:*:Alerts", "arn:aws:sns:us-east-1:111122223333:alerts", "implicitDeny"},
		{"arnnotequals_case_mismatch", "ArnNotEquals", "arn:aws:sns:*:*:Alerts", "arn:aws:sns:us-east-1:111122223333:alerts", "allowed"},
		{"arnnotlike_case_mismatch", "ArnNotLike", "arn:aws:sns:*:*:Alerts", "arn:aws:sns:us-east-1:111122223333:alerts", "allowed"},
		{"arnlike_missing_function_component", "ArnLike", "arn:aws:lambda:us-east-1:*:worker", "arn:aws:lambda:us-east-1:111122223333:function:worker", "implicitDeny"},
		{"arnnotlike_missing_function_component", "ArnNotLike", "arn:aws:lambda:us-east-1:*:worker", "arn:aws:lambda:us-east-1:111122223333:function:worker", "allowed"},
		{"arnlike_with_function_colon", "ArnLike", "arn:aws:lambda:us-east-1:*:function:worker:*", "arn:aws:lambda:us-east-1:111122223333:function:worker:live", "allowed"},
		{"arnlike_resource_colon_preserved", "ArnLike", "arn:aws:s3:::Reports/*", "arn:aws:s3:::Reports/quarter:a", "allowed"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			policy := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{
				"Effect":"Allow","Action":"sqs:SendMessage","Resource":"*",
				"Condition":{%q:{"aws:SourceArn":%q}}
			}]}`, tc.operator, tc.pattern)
			out, err := root.IAM().SimulateCustomPolicy(ctx, &awsiam.SimulateCustomPolicyInput{
				PolicyInputList: []string{policy},
				ActionNames:     []string{"sqs:SendMessage"},
				ContextEntries: []iamtypes.ContextEntry{{
					ContextKeyName:   aws.String("aws:SourceArn"),
					ContextKeyValues: []string{tc.value},
					ContextKeyType:   iamtypes.ContextKeyTypeEnumString,
				}},
			})
			require.NoError(t, err)
			require.Len(t, out.EvaluationResults, 1)
			assert.Equal(t, tc.want, string(out.EvaluationResults[0].EvalDecision))
		})
	}
}

func TestPolicyARNConditionControlsAttachmentsAndPreservesDeniedState(t *testing.T) {
	for _, kind := range []string{"Role", "User", "Group"} {
		t.Run(kind, func(t *testing.T) {
			hardEnv.reset(t)
			ctx := context.Background()
			root := hardEnv.root(t)

			policyOut, err := root.IAM().CreatePolicy(ctx, &awsiam.CreatePolicyInput{
				PolicyName:     aws.String("scope-" + strings.ToLower(kind)),
				PolicyDocument: aws.String(allowPolicy("s3:GetObject", "*")),
			})
			require.NoError(t, err)
			policyARN := aws.ToString(policyOut.Policy.Arn)

			targetName := "scoped-" + strings.ToLower(kind)
			targetARN := createPolicyTarget(t, root, kind, targetName)

			callerName := "scope-caller-" + strings.ToLower(kind)
			_, callerCreds := hardEnv.createUser(t, callerName)
			caller := hardEnv.clients(t, callerCreds)

			_, err = caller.IAM().GetUser(ctx, &awsiam.GetUserInput{UserName: aws.String(callerName)})
			requireAPIError(t, err, 403, "AccessDenied", "iam:GetUser")

			attachAction := "iam:Attach" + kind + "Policy"
			detachAction := "iam:Detach" + kind + "Policy"
			conditionedStatement := func(effect string) string {
				return fmt.Sprintf(
					`{"Effect":%q,"Action":[%q,%q],"Resource":%q,`+
						`"Condition":{"ArnEquals":{"iam:PolicyARN":%q}}}`,
					effect, attachAction, detachAction, targetARN, policyARN)
			}
			putCallerPolicy := func(document string) {
				t.Helper()
				_, perr := root.IAM().PutUserPolicy(ctx, &awsiam.PutUserPolicyInput{
					UserName:       aws.String(callerName),
					PolicyName:     aws.String("attachment-condition"),
					PolicyDocument: aws.String(document),
				})
				require.NoError(t, perr)
			}

			putCallerPolicy(policyDoc(conditionedStatement("Allow")))

			require.NoError(t, changePolicyAttachment(ctx, caller.IAM(), kind, targetName, policyARN, true))
			assert.Equal(t, []string{policyARN}, listAttachedPolicyARNs(t, root, kind, targetName))

			require.NoError(t, changePolicyAttachment(ctx, caller.IAM(), kind, targetName, policyARN, false))
			assert.Empty(t, listAttachedPolicyARNs(t, root, kind, targetName))

			putCallerPolicy(policyDoc(
				`{"Effect":"Allow","Action":"iam:*","Resource":"*"}`,
				conditionedStatement("Deny"),
			))

			err = changePolicyAttachment(ctx, caller.IAM(), kind, targetName, policyARN, true)
			requireAPIError(t, err, 403, "AccessDenied", attachAction, "explicit deny")
			assert.Empty(t, listAttachedPolicyARNs(t, root, kind, targetName))

			require.NoError(t, changePolicyAttachment(ctx, root.IAM(), kind, targetName, policyARN, true))
			assert.Equal(t, []string{policyARN}, listAttachedPolicyARNs(t, root, kind, targetName))

			err = changePolicyAttachment(ctx, caller.IAM(), kind, targetName, policyARN, false)
			requireAPIError(t, err, 403, "AccessDenied", detachAction, "explicit deny")
			assert.Equal(t, []string{policyARN}, listAttachedPolicyARNs(t, root, kind, targetName))
		})
	}
}

func createPolicyTarget(t *testing.T, clients *sdkClients, kind, name string) string {
	t.Helper()
	ctx := context.Background()
	trust := policyDoc(`{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}`)
	switch kind {
	case "Role":
		out, err := clients.IAM().CreateRole(ctx, &awsiam.CreateRoleInput{
			RoleName:                 aws.String(name),
			Path:                     aws.String("/scoped/"),
			AssumeRolePolicyDocument: aws.String(trust),
		})
		require.NoError(t, err)
		return aws.ToString(out.Role.Arn)
	case "User":
		out, err := clients.IAM().CreateUser(ctx, &awsiam.CreateUserInput{
			UserName: aws.String(name),
			Path:     aws.String("/scoped/"),
		})
		require.NoError(t, err)
		return aws.ToString(out.User.Arn)
	case "Group":
		out, err := clients.IAM().CreateGroup(ctx, &awsiam.CreateGroupInput{
			GroupName: aws.String(name),
			Path:      aws.String("/scoped/"),
		})
		require.NoError(t, err)
		return aws.ToString(out.Group.Arn)
	default:
		t.Fatalf("unsupported policy target kind %q", kind)
		return ""
	}
}

func changePolicyAttachment(ctx context.Context, client *awsiam.Client, kind, name, policyARN string, attach bool) error {
	switch kind {
	case "Role":
		if attach {
			_, err := client.AttachRolePolicy(ctx, &awsiam.AttachRolePolicyInput{
				RoleName: aws.String(name), PolicyArn: aws.String(policyARN),
			})
			return err
		}
		_, err := client.DetachRolePolicy(ctx, &awsiam.DetachRolePolicyInput{
			RoleName: aws.String(name), PolicyArn: aws.String(policyARN),
		})
		return err
	case "User":
		if attach {
			_, err := client.AttachUserPolicy(ctx, &awsiam.AttachUserPolicyInput{
				UserName: aws.String(name), PolicyArn: aws.String(policyARN),
			})
			return err
		}
		_, err := client.DetachUserPolicy(ctx, &awsiam.DetachUserPolicyInput{
			UserName: aws.String(name), PolicyArn: aws.String(policyARN),
		})
		return err
	case "Group":
		if attach {
			_, err := client.AttachGroupPolicy(ctx, &awsiam.AttachGroupPolicyInput{
				GroupName: aws.String(name), PolicyArn: aws.String(policyARN),
			})
			return err
		}
		_, err := client.DetachGroupPolicy(ctx, &awsiam.DetachGroupPolicyInput{
			GroupName: aws.String(name), PolicyArn: aws.String(policyARN),
		})
		return err
	default:
		return fmt.Errorf("unsupported policy target kind %q", kind)
	}
}

func listAttachedPolicyARNs(t *testing.T, clients *sdkClients, kind, name string) []string {
	t.Helper()
	ctx := context.Background()
	var arns []string
	switch kind {
	case "Role":
		out, err := clients.IAM().ListAttachedRolePolicies(ctx, &awsiam.ListAttachedRolePoliciesInput{
			RoleName: aws.String(name),
		})
		require.NoError(t, err)
		for _, p := range out.AttachedPolicies {
			arns = append(arns, aws.ToString(p.PolicyArn))
		}
	case "User":
		out, err := clients.IAM().ListAttachedUserPolicies(ctx, &awsiam.ListAttachedUserPoliciesInput{
			UserName: aws.String(name),
		})
		require.NoError(t, err)
		for _, p := range out.AttachedPolicies {
			arns = append(arns, aws.ToString(p.PolicyArn))
		}
	case "Group":
		out, err := clients.IAM().ListAttachedGroupPolicies(ctx, &awsiam.ListAttachedGroupPoliciesInput{
			GroupName: aws.String(name),
		})
		require.NoError(t, err)
		for _, p := range out.AttachedPolicies {
			arns = append(arns, aws.ToString(p.PolicyArn))
		}
	default:
		t.Fatalf("unsupported policy target kind %q", kind)
	}
	return arns
}
