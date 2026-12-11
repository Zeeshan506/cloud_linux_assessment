package filter

import "testing"

func TestClassify(t *testing.T) {
	const root = "/seed"
	const d = "/seed/u1/domains/a.com/public_html/"
	cases := []struct {
		path string
		exec bool
		want bool
	}{
		{d + "index.php", false, true},
		{d + "INDEX.PHP", false, true},
		{d + "a.PhTmL", false, true},
		{d + "a.php5", false, true},
		{d + "a.phar", false, true},
		{d + "a.inc", false, true},
		{d + "a.JS", false, true},
		{d + "a.html", false, true},
		{d + "a.HTM", false, true},
		{d + ".htaccess", false, true},
		{d + "inj_000061.htaccess", false, true},
		{d + "x.HTACCESS", false, true},
		{d + "wp/sub/dir/shell.php", false, true},
		{d + "x.php.tmp123", false, false}, // last ext is tmp123
		{d + "x.php.tmp", false, false},
		{d + "x.php.log", false, false},
		{d + "x.php.swp", false, false},
		{d + "x.php~", false, false},
		{d + ".#x.php", false, false},
		{d + ".x.php.swp", false, false},
		{d + "a.jpg", false, false},
		{d + "a.css", false, false},
		{d + "cache/a.php", false, false},
		{d + "wp/Cache/a.php", false, false}, // case-insensitive dir match
		{d + "tmp/a.php", false, false},
		{d + "sessions/a.php", false, false},
		{d + "session/a.php", false, false},
		{d + "x/.cache/a.php", false, false},
		{d + "cachefoo/a.php", false, true}, // exact segment only
		{d + "cache/a.php", true, true},     // exec overrides dir exclusion
		{d + "a.jpg", true, true},           // exec overrides extension
		{d + "a.log", true, true},
		{"/seed/u1/other/a.php", false, false}, // outside doc root
		{"/seed/u1/other/a.php", true, false},
		{"/seed/public_html", false, false}, // file named like the docroot
		{"/other/public_html/a.php", false, false},
		{"/seed/public_html/a.php", false, true},
		{"/seed/public_html_x/a.php", false, false},
		{"/seed/public_html/cache", false, false},
	}
	for _, c := range cases {
		if got := Classify(root, c.path, c.exec).Relevant; got != c.want {
			t.Errorf("Classify(%q, exec=%v)=%v want %v", c.path, c.exec, got, c.want)
		}
	}
}

func TestCacheAboveDocRootIsNotExcluded(t *testing.T) {
	if !Classify("/seed", "/seed/cache/u1/public_html/a.php", false).Relevant {
		t.Fatal("only segments below the doc root are excluded")
	}
}
