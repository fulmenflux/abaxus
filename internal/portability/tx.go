package portability

import "github.com/jackc/pgx/v5"

var txReadOnlyRepeatable = pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
