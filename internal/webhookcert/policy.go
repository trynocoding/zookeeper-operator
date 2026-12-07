package webhookcert

import (
	"fmt"
	"time"
)

const (
	// Leave room for the warning margin and fit in a time.Duration.
	maxValidityDays     = 100_000
	caWarningMarginDays = 365
	day                 = 24 * time.Hour
)

// Policy controls future issuance and when an existing leaf is due for renewal.
// Updating it does not rewrite an existing certificate's validity period.
type Policy struct {
	CAValidityDays      int
	ServingValidityDays int
	RenewBeforeDays     int
}

func DefaultPolicy() Policy {
	return Policy{CAValidityDays: 36_500, ServingValidityDays: 3_650, RenewBeforeDays: 90}
}

func (p Policy) Validate() error {
	if p.CAValidityDays > maxValidityDays || p.RenewBeforeDays <= 0 ||
		p.RenewBeforeDays >= p.ServingValidityDays || p.ServingValidityDays >= p.CAValidityDays {
		return fmt.Errorf("require 0 < renew-before-days < serving-validity-days < ca-validity-days <= %d", maxValidityDays)
	}
	return nil
}

func (p Policy) caLifetime() time.Duration   { return time.Duration(p.CAValidityDays) * day }
func (p Policy) leafLifetime() time.Duration { return time.Duration(p.ServingValidityDays) * day }
func (p Policy) renewBefore() time.Duration  { return time.Duration(p.RenewBeforeDays) * day }
func (p Policy) warnBeforeCA() time.Duration {
	return time.Duration(p.ServingValidityDays+caWarningMarginDays) * day
}
