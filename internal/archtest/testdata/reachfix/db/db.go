package db

type Conn struct{}

func (*Conn) Exec(string) {}

type Pool struct{ C *Conn }
