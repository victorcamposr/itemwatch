package store

import "testing"

func TestDialectOf(t *testing.T) {
	for dsn, want := range map[string]Dialect{
		"u:p@tcp(db:3306)/itemwatch":                    MariaDB,
		"postgres://u:p@db:5432/itemwatch":              Postgres,
		"postgresql://u:p@db/itemwatch?sslmode=require": Postgres,
	} {
		if got := DialectOf(dsn); got != want {
			t.Errorf("DialectOf(%q) = %s, want %s", dsn, got, want)
		}
	}
}

func TestBind(t *testing.T) {
	q := "UPDATE alerts SET published_at = ? WHERE id = ? AND generation = ?"
	if got := MariaDB.bind(q); got != q {
		t.Errorf("mariadb changed the query: %s", got)
	}
	want := "UPDATE alerts SET published_at = $1 WHERE id = $2 AND generation = $3"
	if got := Postgres.bind(q); got != want {
		t.Errorf("postgres: %s", got)
	}
}

func TestEveryDialectHasItsMigrations(t *testing.T) {
	var counts []int
	for _, d := range []Dialect{MariaDB, Postgres} {
		entries, err := migrations.ReadDir("migrations/" + d.String())
		if err != nil {
			t.Fatal(err)
		}
		counts = append(counts, len(entries))
	}
	if counts[0] == 0 || counts[0] != counts[1] {
		t.Fatalf("migrations per dialect: %v", counts)
	}
}
