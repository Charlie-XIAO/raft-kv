# Run tests for lab4
a:
	go test -v -count=1 -run 4A ./rsm
b:
	go test -v -count=1 -run 4B
c:
	go test -v -count=1 -run 4C ./rsm && go test -v -count=1 -run 4C
full:
	go test -v -count=1 ./rsm && go test -v -count=1

# Run tests for lab4 with race detector
a-race:
	go test -race -v -count=1 -run 4A ./rsm
b-race:
	go test -race -v -count=1 -run 4B
c-race:
	go test -race -v -count=1 -run 4C ./rsm && go test -race -v -count=1 -run 4C
full-race:
	go test -race -v -count=1 ./rsm && go test -race -v -count=1

# Pack up lab4 for submission
lab4a:
	$(MAKE) -C ../../ lab4a
lab4b:
	$(MAKE) -C ../../ lab4b
lab4c:
	$(MAKE) -C ../../ lab4c

porcupine:
	../porcupine.py
clean:
	rm -f /tmp/porcupine-*.html
