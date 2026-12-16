.PHONY: clean compile test jar uberjar repl

all: clean jar install

clean:
	clj -T:build clean

jar:
	clj -T:build jar

test:
	clojure -M:test

install: jar
	clj -T:build install

deploy:
	clojure -X:deploy