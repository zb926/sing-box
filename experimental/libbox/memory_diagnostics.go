package libbox

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
)

// WriteMemoryDiagnostics records allocation evidence locally without opening a
// debug HTTP listener. Each capture replaces the previous snapshot.
func WriteMemoryDiagnostics(directory string) error {
	if err := os.MkdirAll(directory, 0700); err != nil {
		return err
	}
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	summary := struct {
		HeapAlloc    uint64 `json:"heap_alloc"`
		HeapInuse    uint64 `json:"heap_inuse"`
		HeapSys      uint64 `json:"heap_sys"`
		HeapReleased uint64 `json:"heap_released"`
		StackInuse   uint64 `json:"stack_inuse"`
		Sys          uint64 `json:"sys"`
		NumGC        uint32 `json:"num_gc"`
		Goroutines   int    `json:"goroutines"`
	}{stats.HeapAlloc, stats.HeapInuse, stats.HeapSys, stats.HeapReleased, stats.StackInuse, stats.Sys, stats.NumGC, runtime.NumGoroutine()}
	data, err := json.Marshal(summary)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(directory, "go-memory.json"), data, 0600); err != nil {
		return err
	}
	file, err := os.OpenFile(filepath.Join(directory, "heap.pprof"), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	err = pprof.WriteHeapProfile(file)
	closeErr := file.Close()
	if err != nil {
		return err
	}
	return closeErr
}
