// Run this from each Go source tree with the frozen capabilities on stdin.
package main

import (
	"bytes"
	"io"
	"os"

	"github.com/cemc-oper/takler-client/common"
)

func main() {
	doc, err := io.ReadAll(os.Stdin)
	if err != nil {
		panic(err)
	}
	if _, err := common.DecodeQueryV1(doc, "capabilities"); err != nil {
		panic("unmodified v1 response rejected")
	}
	changed := bytes.Replace(doc, []byte("{"), []byte("{\"monitor_v1\":true,"), 1)
	if _, err := common.DecodeQueryV1(changed, "capabilities"); err == nil {
		panic("unknown capability accepted by v1")
	}
}
