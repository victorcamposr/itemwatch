// Package render turns findings into human text in the configured language.
// Alerts are rendered once, when first stored, so the API and every
// notification channel show the same words.
package render

import (
	"fmt"
	"strings"

	"github.com/victorcamposr/itemwatch/internal/detect"
)

// Lang is a supported language tag.
type Lang string

const (
	English    Lang = "en"
	Portuguese Lang = "pt-BR"
)

// ParseLang accepts en and pt-BR (case insensitive); anything else is English.
func ParseLang(s string) Lang {
	if strings.EqualFold(s, "pt-br") || strings.EqualFold(s, "pt") {
		return Portuguese
	}
	return English
}

type catalog struct {
	unhashed, staff, burst, spike, dupe, probe, repeat, ledger string
	probes                                                     map[string]string
	labels                                                     map[string]string
}

var catalogs = map[Lang]catalog{
	English: {
		unhashed: "Item %v reached the ledger without a hash (origin %s)",
		staff:    "Staff created items with %s",
		burst:    "%v items from %s to one player in %s (limit %v)",
		spike:    "Spike in %s: %v items in %s, usually %v",
		dupe:     "Item %s is in %v places at once",
		probe:    "Health check %s is failing",
		repeat:   "%s gave items to the same player again (first time at %v)",
		ledger:   "The item ledger went back: newest id %v is below the cursor %v, reading again from id %v",
		probes: map[string]string{
			"ot-status":  "The game server is not answering status requests",
			"http-login": "The login test is failing, so players may be unable to log in",
			"db-write":   "The state database is refusing writes",
		},
		labels: map[string]string{
			"player": "Player", "origin": "Origin", "hash": "Hash", "occurrences": "Occurrences",
			"severity": "Severity", "reopened": "Reopened after being resolved",
			"info": "info", "warning": "warning", "critical": "critical",
		},
	},
	Portuguese: {
		unhashed: "Item %v chegou ao registro sem hash (origem %s)",
		staff:    "Staff criou itens com %s",
		burst:    "%v itens de %s para um jogador em %s (limite %v)",
		spike:    "Pico em %s: %v itens em %s, o normal é %v",
		dupe:     "Item %s está em %v lugares ao mesmo tempo",
		probe:    "O teste de saúde %s está falhando",
		repeat:   "%s entregou itens de novo ao mesmo jogador (a primeira vez foi em %v)",
		ledger:   "O registro de itens voltou atrás: o último id %v está abaixo do cursor %v, lendo de novo a partir do id %v",
		probes: map[string]string{
			"ot-status":  "O servidor do jogo não está respondendo ao pedido de status",
			"http-login": "O teste de login está falhando, jogadores podem não conseguir entrar",
			"db-write":   "O banco de estado está recusando escrita",
		},
		labels: map[string]string{
			"player": "Jogador", "origin": "Origem", "hash": "Hash", "occurrences": "Ocorrências",
			"severity": "Gravidade", "reopened": "Reaberto depois de resolvido",
			"info": "info", "warning": "atenção", "critical": "crítico",
		},
	},
}

// Title renders the one-line description of a finding.
func Title(lang Lang, f detect.Finding) string {
	c := catalogFor(lang)
	switch f.Rule {
	case "unhashed":
		return fmt.Sprintf(c.unhashed, f.Facts["item_type"], f.Origin)
	case "staff":
		return fmt.Sprintf(c.staff, f.Origin)
	case "burst":
		return fmt.Sprintf(c.burst, f.Facts["events"], f.Origin, f.Facts["window"], f.Facts["limit"])
	case "spike":
		return fmt.Sprintf(c.spike, f.Origin, f.Facts["count"], f.Facts["bucket"], f.Facts["mean"])
	case "dupe":
		return fmt.Sprintf(c.dupe, f.ItemHash, f.Facts["places"])
	case "repeat":
		return fmt.Sprintf(c.repeat, f.Origin, f.Facts["first_at"])
	case detect.LedgerResetRule:
		return fmt.Sprintf(c.ledger, f.Facts["head"], f.Facts["cursor"], f.Facts["resume_from"])
	case detect.ProbeRule:
		if s, ok := c.probes[f.Origin]; ok {
			return s
		}
		return fmt.Sprintf(c.probe, f.Origin)
	}
	return f.Rule
}

// Label returns a field label ("player", "origin", ...) or a severity name.
func Label(lang Lang, key string) string {
	if s, ok := catalogFor(lang).labels[key]; ok {
		return s
	}
	return key
}

func catalogFor(lang Lang) catalog {
	if c, ok := catalogs[lang]; ok {
		return c
	}
	return catalogs[English]
}
