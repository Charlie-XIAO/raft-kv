# Run tests for lab3
a:
	go test -v -count=1 -run 3A
b:
	go test -v -count=1 -run 3B
c:
	go test -v -count=1 -run 3C
d:
	go test -v -count=1 -run 3D
full:
	go test -v -count=1

# Run tests for lab3 with race detector
a-race:
	go test -race -v -count=1 -run 3A
b-race:
	go test -race -v -count=1 -run 3B
c-race:
	go test -race -v -count=1 -run 3C
d-race:
	go test -race -v -count=1 -run 3D
full-race:
	go test -race -v -count=1

# Pack up lab3 for submission
lab3a:
	$(MAKE) -C ../../ lab3a
lab3b:
	$(MAKE) -C ../../ lab3b
lab3c:
	$(MAKE) -C ../../ lab3c
lab3d:
	$(MAKE) -C ../../ lab3d

porcupine:
	../porcupine.py
clean:
	rm -f /tmp/porcupine-*.html
