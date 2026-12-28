package main

import (
	"context"

	"github.com/spf13/cobra"

	"jaiscloud/internal/executor/lambdaruntimesidecar"
)

func lambdaRuntimeSidecarCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "lambda-runtime-sidecar",
		Short: "Run the loopback Lambda Runtime API proxy (used inside function pods)",
		RunE: func(cmd *cobra.Command, args []string) error {
			return lambdaruntimesidecar.Run(context.Background(), lambdaruntimesidecar.ConfigFromEnv())
		},
	}
}
