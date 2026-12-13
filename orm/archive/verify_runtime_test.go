package archive

import (
	"context"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestParseVerifyArgsUsesProvidedSymbolState(t *testing.T) {
	state := catalog.NewCatalogForVenue("runtime")
	if err := state.CacheChecked(&orm.Instrument{ID: 17, Scope: "runtime", Kind: orm.KindSpot, Symbol: "BOUND/USDT", Base: "BOUND", Quote: "USDT"}); err != nil {
		t.Fatal(err)
	}
	args, err := ParseVerifyArgsWithSymbolState(&config.CmdArgs{Pairs: []string{"BOUND/USDT"}}, state, "runtime", "spot")
	if err != nil {
		t.Fatal(err)
	}
	if len(args.Sids) != 1 || args.Sids[0] != 17 {
		t.Fatalf("resolved sids = %v, want [17]", args.Sids)
	}
}

func TestVerifyDataRangesRequiresExplicitDependencies(t *testing.T) {
	if _, err := VerifyDataRangesWithQueries(context.Background(), nil, catalog.NewCatalog(), &VerifyArgs{}); err == nil {
		t.Fatal("nil queries were accepted")
	}
	if _, err := VerifyDataRangesWithQueries(context.Background(), storagetest.TestQueries(t, nil, false), nil, &VerifyArgs{}); err == nil {
		t.Fatal("nil symbol state was accepted")
	}
}
