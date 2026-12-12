package storagebytes

import (
	"fmt"
	"strings"
)

// Table formats results as Markdown, one block per shape. The last
// column is what compress/flate at level 6 would still squeeze out of
// each part; nothing stores that, it says where the next win is.
func Table(results []Result) string {
	var out strings.Builder
	for _, result := range results {
		fmt.Fprintf(&out, "## %s: %d rows in %d epochs\n\n", result.Shape, result.Rows, result.Epochs)
		fmt.Fprintf(&out, "input JSON Lines: %d bytes, %.1f per row\n\n",
			result.InputBytes, float64(result.InputBytes)/float64(max(result.Rows, 1)))
		fmt.Fprintln(&out, "| what | objects | bytes | bytes/row in | flate6 bytes/row |")
		fmt.Fprintln(&out, "| --- | ---: | ---: | ---: | ---: |")
		for _, part := range result.Parts {
			fmt.Fprintf(&out, "| %s | %d | %d | %.2f | %.2f |\n",
				part.Name, part.Objects, part.Bytes, part.PerRow, part.PackedPerRow)
		}
		fmt.Fprintf(&out, "| **%s** | %d | %d | %.2f | %.2f |\n",
			result.Total.Name, result.Total.Objects, result.Total.Bytes, result.Total.PerRow, result.Total.PackedPerRow)
		if len(result.Tables) > 0 {
			fmt.Fprintln(&out, "\n| table | live rows | changes stored | data bytes | bytes/change |")
			fmt.Fprintln(&out, "| --- | ---: | ---: | ---: | ---: |")
			for _, each := range result.Tables {
				fmt.Fprintf(&out, "| %s | %d | %d | %d | %.2f |\n",
					each.Name, each.LiveRows, each.Changes, each.DataBytes, each.BytesPerChange)
			}
		}
		fmt.Fprintln(&out)
	}
	return out.String()
}
