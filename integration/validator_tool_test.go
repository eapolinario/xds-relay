//go:build integration
// +build integration

package integration

import (
	"os"
	"os/exec"
	"path"

	. "github.com/onsi/ginkgo/v2"

	. "github.com/onsi/gomega"
)

const (
	validatorToolBinaryName = "configuration-validator"
	aggregationSubcommand   = "aggregation"
)

var validatorToolTestCases = []legacyTableEntry{
	{
		Description: "a small positive test",
		Parameters: []interface{}{
			"./integration/testdata/keyer_configuration_request_type_match_string_fragment.yaml",
			false,
			"",
		},
	},
	{
		Description: "a more comprehensive positive test - copied from the tech spec",
		Parameters: []interface{}{
			completeKeyerConfiguration,
			false,
			"",
		},
	},
	{
		Description: "a negative test",
		Parameters: []interface{}{
			"./integration/testdata/keyer_configuration_missing_match_predicate.yaml",
			true,
			"invalid KeyerConfiguration.Fragments[0]: embedded message failed validation | caused by: " +
				"invalid KeyerConfiguration_Fragment.Rules[0]: embedded message failed " +
				"validation | caused by: invalid KeyerConfiguration_Fragment_Rule.Match: value is " +
				"required",
		},
	},
	{
		Description: "a negative test containing an inexistent file",
		Parameters: []interface{}{
			"bogus-file.yaml",
			true,
			"open bogus-file.yaml: no such file or directory",
		},
	},
}

var _ = Describe("Integration tests for the validator tool", func() {
	describeLegacyTable("table driven integration tests for the validator tool",
		func(ymlFilename string, wantErr bool, errorMessage string) {
			dir, err := os.Getwd()
			Expect(err).To(BeNil())

			// #nosec G204
			cmd := exec.Command(path.Join(dir, "bin", validatorToolBinaryName), aggregationSubcommand, "--path", ymlFilename)
			output, err := cmd.CombinedOutput()
			if wantErr {
				Expect(err).NotTo(BeNil())
				// There is an extra newline in the output.
				Expect(string(output)).Should(HaveSuffix(errorMessage + "\n"))
			} else {
				Expect(err).NotTo(HaveOccurred(), "command output:\n%s", output)
			}
		}, validatorToolTestCases...)

	It("should fail if --config-file flag is missing", func() {
		dir, err := os.Getwd()
		Expect(err).To(BeNil())

		// #nosec G204
		cmd := exec.Command(path.Join(dir, "bin", validatorToolBinaryName), aggregationSubcommand)
		output, _ := cmd.CombinedOutput()
		Expect(string(output)).Should(HavePrefix("Error: required flag(s) \"path\" not set"))
	})
})
