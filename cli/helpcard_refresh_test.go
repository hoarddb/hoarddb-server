package cli

import (
	"encoding/json"
	"strings"
	"testing"
)

// refreshCard is the part of `help --json` the v1.4 docs refresh checks: the
// one-shot flags of hoarddb itself, the create database options, the marked
// configuration keys and the reason each unavailable statement carries.
type refreshCard struct {
	Statements []struct {
		ID        string   `json:"id"`
		Examples  []string `json:"examples"`
		Arguments []struct {
			Name string   `json:"name"`
			Kind string   `json:"kind"`
			Keys []string `json:"keys"`
		} `json:"arguments"`
		Unavailable *struct {
			Reason string `json:"reason"`
		} `json:"unavailable"`
	} `json:"statements"`
	Commands []struct {
		ID       string   `json:"id"`
		Verb     string   `json:"verb"`
		Examples []string `json:"examples"`
		Flags    []struct {
			Name  string `json:"name"`
			Usage string `json:"usage"`
		} `json:"flags"`
	} `json:"commands"`
	ConfigKeys []struct {
		YAML    string `json:"yaml"`
		Env     string `json:"env"`
		Retired bool   `json:"retired"`
		Refused string `json:"refused"`
	} `json:"config_keys"`
}

func decodeRefreshCard(t *testing.T) refreshCard {
	t.Helper()
	_, stdout, stderr := runHelpJSON(t)
	var card refreshCard
	if err := json.Unmarshal([]byte(stdout), &card); err != nil {
		t.Fatalf("help --json did not print one JSON document: %v\nstderr: %s", err, stderr)
	}
	return card
}

func TestHelpCardListsHoarddbCommandAndOmitsRetiredToken(t *testing.T) {
	card := decodeRefreshCard(t)
	var hoarddbFlags map[string]string
	for _, command := range card.Commands {
		if command.ID == "cli.hoarddb" {
			hoarddbFlags = map[string]string{}
			for _, flag := range command.Flags {
				hoarddbFlags[flag.Name] = flag.Usage
			}
			if len(command.Examples) == 0 {
				t.Error("cli.hoarddb carries no example")
			}
		}
		for _, flag := range command.Flags {
			if flag.Name == retiredTokenFlagName {
				t.Errorf("%s still lists the retired -%s flag", command.ID, retiredTokenFlagName)
			}
		}
	}
	if hoarddbFlags == nil {
		t.Fatal("commands has no cli.hoarddb entry")
	}
	for _, want := range []string{"c", "f", "db", "json", "continue-on-error", "password-file",
		"password-stdin", "fingerprint", "insecure"} {
		if _, ok := hoarddbFlags[want]; !ok {
			t.Errorf("cli.hoarddb lists no -%s flag", want)
		}
	}
}

func TestMainHelpNamesAccountAndUserName(t *testing.T) {
	_, _, help := runMainCapturing(t, "-h")
	if strings.Contains(help, "root username") || strings.Contains(help, "root password") {
		t.Errorf("hoarddb -h still calls the login root:\n%s", help)
	}
	if !strings.Contains(help, "user name") || !strings.Contains(help, "the account's password") {
		t.Errorf("hoarddb -h does not say user name and the account's password:\n%s", help)
	}
}

func TestHelpCardCreateDatabaseOptionsAndMemoryExample(t *testing.T) {
	card := decodeRefreshCard(t)
	for _, statement := range card.Statements {
		if statement.ID != "form.create-database" {
			continue
		}
		memory := false
		for _, example := range statement.Examples {
			if strings.Contains(example, "storage: memory") {
				memory = true
			}
		}
		if !memory {
			t.Errorf("form.create-database examples %v have no memory database example", statement.Examples)
		}
		for _, argument := range statement.Arguments {
			if argument.Kind != "database_options" {
				continue
			}
			got := strings.Join(argument.Keys, ",")
			if got != "replication_factor,storage,durability" {
				t.Errorf("form.create-database database_options keys = %q, want replication_factor,storage,durability", got)
			}
			return
		}
		t.Error("form.create-database has no database_options argument")
		return
	}
	t.Fatal("help --json has no form.create-database statement")
}

func TestHelpCardConfigKeysMarksRetiredRefusedAndDropsUnread(t *testing.T) {
	card := decodeRefreshCard(t)
	seenRetired, seenRefused := false, false
	for _, key := range card.ConfigKeys {
		switch key.Env {
		case "HOARDDB_AUTO_REBALANCE", "HOARDDB_WRITE_CONCERN":
			t.Errorf("config_keys still lists the unread setting %s", key.Env)
		case "HOARDDB_CLUSTER_ENABLED":
			seenRetired = true
			if !key.Retired {
				t.Errorf("config_keys does not mark %s retired", key.Env)
			}
		case "HOARDDB_REPLICATION_FACTOR":
			seenRefused = true
			if key.Refused == "" {
				t.Errorf("config_keys does not mark %s refused", key.Env)
			}
		}
	}
	if !seenRetired {
		t.Error("config_keys dropped HOARDDB_CLUSTER_ENABLED instead of marking it retired")
	}
	if !seenRefused {
		t.Error("config_keys dropped HOARDDB_REPLICATION_FACTOR instead of marking it refused")
	}
}

func TestHelpCardUnavailableReasonsAreSpecific(t *testing.T) {
	card := decodeRefreshCard(t)
	reasons := map[string]string{}
	for _, statement := range card.Statements {
		if statement.Unavailable != nil {
			reasons[statement.ID] = statement.Unavailable.Reason
		}
	}
	if len(reasons) == 0 {
		t.Fatal("help --json marks no statement unavailable")
	}
	for id, reason := range reasons {
		if reason == "" || reason == "Not available yet." || !strings.Contains(reason, "Not available yet") {
			t.Errorf("%s: reason %q is not a specific 'Not available yet' sentence", id, reason)
		}
		quoted := u51Quotes(reason, func(string) bool { return true })
		if len(quoted) == 0 {
			t.Errorf("%s: reason %q quotes no statement to use instead", id, reason)
		}
		for _, command := range quoted {
			if _, err := Parse(u51Instantiate(t, command), "app"); err != nil {
				t.Errorf("%s: reason quotes %q, which does not parse: %v", id, command, err)
			}
		}
	}
	for id, words := range map[string][]string{
		"form.drop-database":    {"drop bucket"},
		"form.show-placement":   {"nodes"},
		"form.show-replication": {"status seeding"},
		"form.remove-node":      {"server", "follows"},
		"form.leave":            {"nodes"},
	} {
		reason, ok := reasons[id]
		if !ok {
			t.Errorf("help --json has no unavailable %s", id)
			continue
		}
		for _, word := range words {
			if !strings.Contains(reason, word) {
				t.Errorf("%s: reason %q does not name %q", id, reason, word)
			}
		}
	}
}
