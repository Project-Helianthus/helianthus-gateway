package main

import "fmt"

// generationTaskFailureLine is the one text of a failed start-up unit. The
// generation runner and the host's unit hook both print it.
func generationTaskFailureLine(task string, native uint64, err error) string {
	return fmt.Sprintf("ebus generation task failed task=%s native_generation=%d err=%v", task, native, err)
}
