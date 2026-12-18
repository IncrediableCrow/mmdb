package adapter

import (
	"reflect"
	"testing"

	"mmdb/src/postgres/writeset"
)

func TestExecutionReadDependencyBudget(t *testing.T) {
	var backend executionBackend
	initial := writeset.ReadDependency{Relation: 1, ID: 90, Cut: 7}
	if !backend.addReadDependency(initial) {
		t.Fatal("первая зависимость не принята")
	}
	for _, cut := range []uint64{10, 5, 6} {
		next := initial
		next.Cut = cut
		if !backend.addReadDependency(next) {
			t.Fatal("точный повтор не принят")
		}
	}
	if len(backend.reads) != 1 || backend.reads[0].Cut != 5 {
		t.Fatal("потерян ранний verified cut")
	}

	fill := func(b *executionBackend) {
		for key := range writeset.MaxReadDependencies {
			b.addReadDependency(writeset.ReadDependency{Relation: 1, ID: int64(key)})
		}
	}
	backend = executionBackend{}
	fill(&backend)
	if backend.addReadDependency(initial) || len(backend.reads) != writeset.MaxReadDependencies {
		t.Fatal("превышен бюджет зависимостей")
	}
	allocations := testing.AllocsPerRun(20, func() {
		var fixture executionBackend
		fill(&fixture)
	})
	t.Logf("max_dependencies=%d capacity=%d backing_bytes=%d allocation_count=%.0f",
		len(backend.reads), cap(backend.reads), reflect.TypeFor[writeset.ReadDependency]().Size()*uintptr(cap(backend.reads)), allocations)
}
