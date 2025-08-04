# Test key-value server with reliable network (-race for race detection)
reliable:
	go test -v -run Reliable
reliable-race:
	go test -race -v -run Reliable

# Test the locked key-value server with reliable network (-race for race detection)
lock-reliable:
	cd lock && go test -v -run Reliable
lock-reliable-race:
	cd lock && go test -race -v -run Reliable

# Test key-value server with possibly unreliable network (-race for race detection)
full:
	go test -v
full-race:
	go test -race -v

# Test the locked key-value server with possibly unreliable network (-race for race detection)
lock-full:
	cd lock && go test -v
lock-full-race:
	cd lock && go test -race -v

# Pack up lab2 for submission
lab2:
	$(MAKE) -C ../../ lab2
