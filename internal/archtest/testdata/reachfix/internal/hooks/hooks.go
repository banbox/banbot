package hooks

type Token struct{ v uint32 }

func Mint() Token { return Token{1} }
