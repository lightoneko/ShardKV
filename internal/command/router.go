package command

import (
	"math"
	"mini-redis/internal/resp"
	"mini-redis/internal/store"
	"strconv"
	"strings"
	"time"
)

var okBytes = []byte("OK")
var pongBytes = []byte("PONG")

type CmdFunc func(args [][]byte) resp.Value

type Router struct {
	s     store.Store
	table map[string]CmdFunc
}

func (r *Router) PING(args [][]byte) resp.Value {
	if len(args) == 0 {
		return resp.Value{Type: resp.SimpleString, Bulk: pongBytes}
	} else if len(args) == 1 {
		return resp.Value{Type: resp.BulkString, Bulk: args[0]}
	} else {
		return wrongArgsErr("PING")
	}
}

func (r *Router) ECHO(args [][]byte) resp.Value {
	if len(args) == 1 {
		return resp.Value{Type: resp.BulkString, Bulk: args[0]}
	} else {
		return wrongArgsErr("ECHO")
	}
}

func (r *Router) GET(args [][]byte) resp.Value {
	if len(args) != 1 {
		return wrongArgsErr("GET")
	}

	item, ok := r.s.Get(string(args[0]))
	if !ok {
		return resp.Value{Type: resp.BulkString, IsNull: true}
	}

	return resp.Value{Type: resp.BulkString, Bulk: item}
}

const ex string = "EX"
const px string = "PX"
const pxat string = "PXAT"

const nx string = "NX"
const xx string = "XX"

func (r *Router) SET(args [][]byte) resp.Value {
	if len(args) < 2 {
		return wrongArgsErr("SET")
	}

	if len(args) > 2 {
		existStatus := 0
		expireStatus := 0
		expireTimeString := ""
		expireTime := int64(0)

		for i := 2; i < len(args); i++ {
			argsi := strings.ToUpper(string(args[i]))

			if argsi == ex {
				if expireStatus != 0 && expireStatus != store.EX {
					return resp.Value{Type: resp.Error, Bulk: []byte("ERR syntax error")}
				}

				expireStatus = store.EX

				if i+1 < len(args) {
					expireTimeString = strings.ToUpper(string(args[i+1]))
					i++
				} else {
					return resp.Value{Type: resp.Error, Bulk: []byte("ERR syntax error")}
				}

				continue
			} else if argsi == px {
				if expireStatus != 0 && expireStatus != store.PX {
					return resp.Value{Type: resp.Error, Bulk: []byte("ERR syntax error")}
				}

				expireStatus = store.PX

				if i+1 < len(args) {
					expireTimeString = strings.ToUpper(string(args[i+1]))
					i++
				} else {
					return resp.Value{Type: resp.Error, Bulk: []byte("ERR syntax error")}
				}

				continue
			} else if argsi == pxat && expireStatus != store.PXAT {
				if expireStatus != 0 {
					return resp.Value{Type: resp.Error, Bulk: []byte("ERR syntax error")}
				}

				expireStatus = store.PXAT

				if i+1 < len(args) {
					expireTimeString = strings.ToUpper(string(args[i+1]))
					i++
				} else {
					return resp.Value{Type: resp.Error, Bulk: []byte("ERR syntax error")}
				}

				continue
			}

			if argsi == nx {
				if existStatus == store.XX {
					return resp.Value{Type: resp.Error, Bulk: []byte("ERR syntax error")}
				}

				existStatus = store.NX
				continue
			} else if argsi == xx {
				if existStatus == store.NX {
					return resp.Value{Type: resp.Error, Bulk: []byte("ERR syntax error")}
				}

				existStatus = store.XX
				continue
			}

			//must match according syntax
			return resp.Value{Type: resp.Error, Bulk: []byte("ERR syntax error")}
		}

		setStatus := true

		if expireStatus == store.NoExpireTime {
			opt := store.SetOption{
				ExistStatus:  existStatus,
				ExpireStatus: expireStatus,
				ExpireTime:   expireTime,
			}

			setStatus = r.s.SetWithOption(string(args[0]), args[1], opt)

			if setStatus == false {
				switch existStatus {
				case store.NX:
					return resp.Value{Type: resp.BulkString, IsNull: true}
				case store.XX:
					return resp.Value{Type: resp.BulkString, IsNull: true}
				}
			}

			return resp.Value{Type: resp.SimpleString, Bulk: okBytes}
		}

		expireTime, err := strconv.ParseInt(expireTimeString, 10, 64)
		if err != nil {
			return resp.Value{Type: resp.Error, Bulk: []byte("ERR value is not an integer or out of range")}
		}

		if expireTime <= 0 {
			return resp.Value{Type: resp.Error, Bulk: []byte("ERR invalid expire time in 'set' command")}
		}

		switch expireStatus {
		case store.EX:
			if expireTime > math.MaxInt64/1000 || expireTime < math.MinInt64/1000 {
				return resp.Value{Type: resp.Error, Bulk: []byte("ERR invalid expire time in 'set' command")}
			}

			nowMs := time.Now().UnixMilli()

			if expireTime*1000 > math.MaxInt64-nowMs {
				return resp.Value{Type: resp.Error, Bulk: []byte("ERR invalid expire time in 'set' command")}
			} else {
				expireTime = expireTime * 1000
			}
		case store.PX:
			nowMs := time.Now().UnixMilli()

			if expireTime > math.MaxInt64-nowMs {
				return resp.Value{Type: resp.Error, Bulk: []byte("ERR invalid expire time in 'set' command")}
			} else {
				//expireTime = expireTime
			}
		} // PXAT 的 已经在 store里判了 虽然乱了点

		opt := store.SetOption{
			ExistStatus:  existStatus,
			ExpireStatus: expireStatus,
			ExpireTime:   expireTime,
		}

		setStatus = r.s.SetWithOption(string(args[0]), args[1], opt)

		if setStatus == false {
			switch existStatus {
			case store.NX:
				return resp.Value{Type: resp.BulkString, IsNull: true}
			case store.XX:
				return resp.Value{Type: resp.BulkString, IsNull: true}
			}
		}

		//还有重复参数的也得判错

		return resp.Value{Type: resp.SimpleString, Bulk: okBytes}
	}

	r.s.Set(string(args[0]), args[1])

	return resp.Value{Type: resp.SimpleString, Bulk: okBytes}
}

func (r *Router) DEL(args [][]byte) resp.Value {
	if len(args) <= 0 {
		return wrongArgsErr("DEL")
	}

	dst := bytesSliceToStrings(args)

	count := r.s.Del(dst)

	return resp.Value{Type: resp.Integer, Int: count}
}

func (r *Router) EXISTS(args [][]byte) resp.Value {
	if len(args) <= 0 {
		return wrongArgsErr("EXISTS")
	}

	dst := bytesSliceToStrings(args)

	count := r.s.Exists(dst)

	return resp.Value{Type: resp.Integer, Int: count}
}

func (r *Router) EXPIRE(args [][]byte) resp.Value {
	if len(args) != 2 {
		if len(args) < 2 {
			return wrongArgsErr("EXPIRE")
		}

		if len(args) > 2 {
			return resp.Value{Type: resp.Error, Bulk: []byte(("ERR Unsupported option " + string(args[2])))}
		}
	}

	rInt, err := strconv.ParseInt(string(args[1]), 10, 64)
	if err != nil {
		return resp.Value{Type: resp.Error, Bulk: []byte("ERR value is not an integer or out of range")}
	}

	if rInt > math.MaxInt64/1000 || rInt < math.MinInt64/1000 {
		return resp.Value{Type: resp.Error, Bulk: []byte("ERR invalid expire time in 'expire' command")}
	}

	nowMs := time.Now().UnixMilli()

	var ExpireMs int64

	if rInt*1000 > math.MaxInt64-nowMs {
		return resp.Value{Type: resp.Error, Bulk: []byte("ERR invalid expire time in 'expire' command")}
	} else {
		ExpireMs = rInt * 1000
	}

	ok := r.s.Expire(string(args[0]), ExpireMs)

	if !ok {
		return resp.Value{Type: resp.Integer, Int: 0}
	}

	return resp.Value{Type: resp.Integer, Int: 1}
}

func (r *Router) PEXPIRE(args [][]byte) resp.Value {
	if len(args) != 2 {
		if len(args) < 2 {
			return wrongArgsErr("PEXPIRE")
		}

		if len(args) > 2 {
			return resp.Value{Type: resp.Error, Bulk: []byte(("ERR Unsupported option " + string(args[2])))}
		}
	}

	rInt, err := strconv.ParseInt(string(args[1]), 10, 64)
	if err != nil {
		return resp.Value{Type: resp.Error, Bulk: []byte("ERR value is not an integer or out of range")}
	}

	nowMs := time.Now().UnixMilli()

	var ExpireMs int64

	if rInt > math.MaxInt64-nowMs {
		return resp.Value{Type: resp.Error, Bulk: []byte("ERR invalid expire time in 'pexpire' command")}
	} else {
		ExpireMs = rInt
	}

	ok := r.s.Expire(string(args[0]), ExpireMs)

	if !ok {
		return resp.Value{Type: resp.Integer, Int: 0}
	}

	return resp.Value{Type: resp.Integer, Int: 1}
}

func (r *Router) TTL(args [][]byte) resp.Value {
	if len(args) != 1 {
		return wrongArgsErr("TTL")
	}

	pInt := r.s.PTTL(string(args[0]))

	if pInt < 0 {
		return resp.Value{Type: resp.Integer, Int: pInt}
	}

	sInt := pInt/1000 + (pInt%1000+500)/1000

	return resp.Value{Type: resp.Integer, Int: sInt}
}

func (r *Router) PTTL(args [][]byte) resp.Value {
	if len(args) != 1 {
		return wrongArgsErr("PTTL")
	}

	pInt := r.s.PTTL(string(args[0]))

	return resp.Value{Type: resp.Integer, Int: pInt}
}

func (r *Router) PERSIST(args [][]byte) resp.Value {
	if len(args) != 1 {
		return wrongArgsErr("PERSIST")
	}

	ok := r.s.Persist(string(args[0]))

	if !ok {
		return resp.Value{Type: resp.Integer, Int: 0}
	}

	return resp.Value{Type: resp.Integer, Int: 1}
}

func (r *Router) COMMAND(args [][]byte) resp.Value {
	return resp.Value{Type: resp.Array}
}

func (r *Router) CLIENT(args [][]byte) resp.Value {
	return resp.Value{Type: resp.SimpleString, Bulk: okBytes}
}

func (r *Router) CONFIG(args [][]byte) resp.Value {
	return resp.Value{Type: resp.Array}
}

func NewRouter(s store.Store) *Router {
	r := Router{
		s:     s,
		table: make(map[string]CmdFunc),
	}
	r.register()

	return &r
}

func (r *Router) register() {
	r.table["PING"] = r.PING
	r.table["ECHO"] = r.ECHO
	r.table["GET"] = r.GET
	r.table["SET"] = r.SET
	r.table["DEL"] = r.DEL
	r.table["EXISTS"] = r.EXISTS
	r.table["COMMAND"] = r.COMMAND
	r.table["CLIENT"] = r.CLIENT
	r.table["CONFIG"] = r.CONFIG
	r.table["EXPIRE"] = r.EXPIRE
	r.table["PEXPIRE"] = r.PEXPIRE
	r.table["TTL"] = r.TTL
	r.table["PTTL"] = r.PTTL
	r.table["PERSIST"] = r.PERSIST
}

func (r *Router) Execute(args [][]byte) resp.Value {
	if len(args) == 0 {
		return resp.Value{Type: resp.Error, Bulk: []byte("ERR empty command")}
	}

	cmd := strings.ToUpper(string(args[0]))

	fn, ok := r.table[cmd]
	if !ok {
		return unknownCmdErr(args)
	}

	return fn(args[1:])
}

func bytesSliceToStrings(src [][]byte) []string {
	dst := make([]string, len(src))
	for i, b := range src {
		dst[i] = string(b)
	}
	return dst
}

func wrongArgsErr(cmd string) resp.Value {
	return resp.Value{Type: resp.Error, Bulk: []byte("ERR wrong number of arguments for '" + strings.ToLower(cmd) + "' command")}
}

func unknownCmdErr(args [][]byte) resp.Value {
	strErr := "ERR unknown command '" + string(args[0]) + "', with args beginning with: "
	for i := 1; i < len(args); i++ {
		strErr = strErr + "'" + string(args[i]) + "' "
	}

	return resp.Value{Type: resp.Error, Bulk: []byte(strErr)}
}
