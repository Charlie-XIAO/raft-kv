# Run tests for lab5
a:
	go test -v -count=1 -run 5A
b:
	go test -v -count=1 -run 5B
c:
	go test -v -count=1 -run 5C
full:
	go test -v -count=1

# Run tests for lab5 with race detector
a-race:
	go test -race -v -count=1 -run 5A
b-race:
	go test -race -v -count=1 -run 5B
c-race:
	go test -race -v -count=1 -run 5C
full-race:
	go test -race -v -count=1

# Pack up lab5 for submission
lab5a:
	$(MAKE) -C ../../ lab5a
lab5b:
	$(MAKE) -C ../../ lab5b
lab5c:
	$(MAKE) -C ../../ lab5c

porcupine:
	../porcupine.py
clean:
	rm -f /tmp/porcupine-*.html
