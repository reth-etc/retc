package tests

import "github.com/ethereum/go-ethereum/params"

// Registers the Classic and Mordor chain configs as t8n rulesets; rules follow env.currentNumber.
func init() {
	Forks["ETC_Classic"] = params.ClassicChainConfig
	Forks["ETC_Mordor"] = params.MordorChainConfig
}
