package storagecontract

import (
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
)

// These applications come from the Ipile core banking system. Callers decide and
// save the events. The rules refuse whatever the bank does not allow.

// LedgerRules let accounts be opened and journals be posted. Every posting
// states the new balance of its account. An account cannot go below zero unless
// it is the bank's own.
var LedgerRules = []string{
	`{"rule":"account-opened-once","on":"AccountOpened","find":{"same":[{"__eventType":"AccountOpened","account":{"$":"event.account"}}]},
	  "require":{"account is new":{"$not":{"$equal":[{"$":"same.account"},{"$":"event.account"}]}},"balance is zero":{"$equal":[{"$":"event.balance"},"0"]}}}`,
	`{"rule":"journal-balances","on":"JournalPosted","find":{"same":[{"__eventType":"JournalPosted","journal":{"$":"event.journal"}}]},
	  "require":{"journal is new":{"$not":{"$equal":[{"$":"same.journal"},{"$":"event.journal"}]}},
	    "debits equal credits":{"$equal":[{"$sum":"event.lines.debit"},{"$sum":"event.lines.credit"}]}}}`,
	`{"rule":"line-amounts","on":"JournalPosted","each":{"line":{"in":"event.lines"}},
	  "require":{"debit is not negative":{"$at_most":[0,{"$":"line.debit"}]},"credit is not negative":{"$at_most":[0,{"$":"line.credit"}]}}}`,
	`{"rule":"enough-money","on":"JournalPosted","each":{"line":{"in":"event.lines","by":"account"}},
	  "find":{"account":[{"__eventType":["AccountOpened","AccountPosted"],"account":{"$":"line.account"}}]},
	  "require":{"enough money":{"$any":[
	    {"$at_most":[0,{"$subtract":[{"$add":[{"$":"account.balance"},{"$sum":"line.credit"}]},{"$sum":"line.debit"}]}]},
	    {"$at_most":[{"$sum":"line.debit"},{"$sum":"line.credit"}]},
	    {"$equal":[{"$":"line.account"},"bank"]}]}}}`,
	`{"rule":"balance-follows","on":"AccountPosted",
	  "find":{"account":[{"__eventType":["AccountOpened","AccountPosted"],"account":{"$":"event.account"}}],
	    "journal":[{"__eventType":"JournalPosted","journal":{"$":"event.journal"}}]},
	  "require":{"journal exists":{"$equal":[{"$":"journal.journal"},{"$":"event.journal"}]},
	    "balance is right":{"$equal":[{"$":"event.balance"},{"$subtract":[{"$add":[{"$":"account.balance"},{"$":"event.credit"}]},{"$":"event.debit"}]}]}}}`,
}

// Bank is a caller's own bookkeeping: the balance of every account.
type Bank map[string]int

// Line is one line of a journal.
type Line struct {
	Account       string
	Debit, Credit int
}

func (l Line) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]string{"account": l.Account, "debit": fmt.Sprint(l.Debit), "credit": fmt.Sprint(l.Credit)})
}

// OpenAccount returns the event that opens an account.
func OpenAccount(name string) orisun.PreparedEvent {
	return prepared("AccountOpened", map[string]any{"account": name, "balance": "0"})
}

// Post returns a journal, with a posting for each of its accounts, and the
// balances that follow from it.
func (b Bank) Post(journal string, lines ...Line) (orisun.PreparedEventBatch, Bank) {
	next := maps.Clone(b)
	total := map[string]*Line{}
	for _, line := range lines {
		of := total[line.Account]
		if of == nil {
			of = &Line{}
			total[line.Account] = of
		}
		of.Debit, of.Credit = of.Debit+line.Debit, of.Credit+line.Credit
		next[line.Account] += line.Credit - line.Debit
	}
	events := orisun.PreparedEventBatch{prepared("JournalPosted", map[string]any{"journal": journal, "lines": lines})}
	for _, account := range slices.Sorted(maps.Keys(total)) {
		events = append(events, prepared("AccountPosted", map[string]any{"journal": journal, "account": account,
			"debit": fmt.Sprint(total[account].Debit), "credit": fmt.Sprint(total[account].Credit), "balance": fmt.Sprint(next[account])}))
	}
	return events, next
}

// Move is a journal that moves an amount between two accounts.
func (b Bank) Move(journal, from, to string, amount int) (orisun.PreparedEventBatch, Bank) {
	return b.Post(journal, Line{Account: from, Debit: amount}, Line{Account: to, Credit: amount})
}

func prepared(eventType string, fields map[string]any) orisun.PreparedEvent {
	data, err := json.Marshal(fields)
	if err != nil {
		panic(err)
	}
	return orisun.PreparedEvent{EventType: eventType, DataJSON: string(data), MetadataJSON: `{}`}
}

const (
	repaymentStages = `["LoanRepaymentProposed","LoanRepaymentSubmitted","LoanRepaymentRejected","LoanRepaymentCancelled","LoanRepaymentAuthorized","LoanRepaymentUsed"]`
	findProposal    = `"proposal":[{"__eventType":"LoanRepaymentProposed","proposal":{"$":"event.proposal"}}]`
	findStage       = `"stage":[{"__eventType":` + repaymentStages + `,"proposal":{"$":"event.proposal"}}]`
	findLoan        = `"loan":[{"__eventType":["LoanStarted","LoanRepaid"],"loan":{"$":"proposal.loan"}}]`
	owed            = `{"$add":[{"$":"loan.interest"},{"$":"loan.principal"}]}`
	byMaker         = `{"$equal":[{"$":"proposal.by"},{"$":"event.by"}]}`
	sameLoan        = `"loan is the proposal's":{"$equal":[{"$":"proposal.loan"},{"$":"event.loan"}]}`
	toInterest      = `{"$min":[{"$":"proposal.amount"},{"$":"loan.interest"}]}`
)

func stageIs(stages ...string) string {
	var options []string
	for _, stage := range stages {
		options = append(options, `{"$equal":[{"$":"stage.__eventType"},"LoanRepayment`+stage+`"]}`)
	}
	return `{"$any":[` + strings.Join(options, ",") + `]}`
}

// LoanRules guard a loan repayment from its proposal, through approval by a
// second person, to the money: interest first, then principal. A loan can be
// settled once nothing is owed.
var LoanRules = []string{
	`{"rule":"start-loan","on":"LoanStarted","find":{"same":[{"__eventType":"LoanStarted","loan":{"$":"event.loan"}}]},
	  "require":{"loan is new":{"$not":{"$equal":[{"$":"same.loan"},{"$":"event.loan"}]}}}}`,
	`{"rule":"propose","on":"LoanRepaymentProposed",
	  "find":{"loan":[{"__eventType":["LoanStarted","LoanRepaid"],"loan":{"$":"event.loan"}}],` + findProposal + `,
	    "stage":[{"__eventType":` + repaymentStages + `,"loan":{"$":"event.loan"}}]},
	  "require":{"loan exists":{"$equal":[{"$":"loan.loan"},{"$":"event.loan"}]},
	    "proposal is new":{"$not":{"$equal":[{"$":"proposal.proposal"},{"$":"event.proposal"}]}},
	    "no other repayment is open":{"$not":` + stageIs("Proposed", "Submitted", "Authorized") + `},
	    "amount is positive":{"$less_than":[0,{"$":"event.amount"}]},
	    "amount is owed":{"$at_most":[{"$":"event.amount"},` + owed + `]}}}`,
	`{"rule":"submit","on":"LoanRepaymentSubmitted","find":{` + findProposal + `,` + findStage + `},
	  "require":{` + sameLoan + `,"stage allows it":` + stageIs("Proposed") + `,"only the maker submits":` + byMaker + `}}`,
	`{"rule":"cancel","on":"LoanRepaymentCancelled","find":{` + findProposal + `,` + findStage + `},
	  "require":{` + sameLoan + `,"stage allows it":` + stageIs("Proposed", "Submitted") + `,"only the maker cancels":` + byMaker + `}}`,
	`{"rule":"reject","on":"LoanRepaymentRejected","find":{` + findProposal + `,` + findStage + `},
	  "require":{` + sameLoan + `,"stage allows it":` + stageIs("Submitted") + `,"checker is not the maker":{"$not":` + byMaker + `}}}`,
	`{"rule":"authorize","on":"LoanRepaymentAuthorized","find":{` + findLoan + `,` + findProposal + `,` + findStage + `},
	  "require":{` + sameLoan + `,"stage allows it":` + stageIs("Submitted") + `,"checker is not the maker":{"$not":` + byMaker + `},
	    "amount is still owed":{"$at_most":[{"$":"proposal.amount"},` + owed + `]}}}`,
	`{"rule":"use","on":"LoanRepaymentUsed","find":{` + findProposal + `,` + findStage + `},
	  "require":{` + sameLoan + `,"repayment is authorized":` + stageIs("Authorized") + `}}`,
	`{"rule":"repay","on":"LoanRepaid","find":{"paid":[{"__eventType":"LoanRepaid","proposal":{"$":"event.proposal"}}],` + findLoan + `,` + findProposal + `,` + findStage + `},
	  "require":{` + sameLoan + `,"repayment is used":` + stageIs("Used") + `,
	    "money moves once":{"$not":{"$equal":[{"$":"paid.proposal"},{"$":"event.proposal"}]}},
	    "interest is paid first":{"$equal":[{"$":"event.interest"},{"$subtract":[{"$":"loan.interest"},` + toInterest + `]}]},
	    "principal is right":{"$equal":[{"$":"event.principal"},{"$subtract":[{"$":"loan.principal"},{"$subtract":[{"$":"proposal.amount"},` + toInterest + `]}]}]}}}`,
	`{"rule":"settle","on":"LoanSettled","find":{"loan":[{"__eventType":["LoanStarted","LoanRepaid"],"loan":{"$":"event.loan"}}]},
	  "when":{"$not":{"$equal":[{"$":"event.reason"},"written off"]}},
	  "require":{"nothing is owed":{"$equal":[` + owed + `,"0"]}}}`,
}

// application drives one application in an empty boundary.
type application struct {
	*testing.T
	saver    orisun.EventsSaver
	reader   orisun.EventsRetriever
	boundary string
	rng      *rand.Rand
	accepted int
	refused  int
}

// start defines the rules under random names, because the order of names must
// not affect any outcome.
func (a *application) start(definitions []string) {
	a.Helper()
	for i, order := range a.rng.Perm(len(definitions)) {
		_, rest, _ := strings.Cut(definitions[order], ",")
		_, _, err := a.save(orisun.PreparedEvent{EventType: orisun.RuleDefinedEventType, MetadataJSON: `{}`,
			DataJSON: fmt.Sprintf(`{"rule":"%03d-%d",%s`, a.rng.Intn(1000), i, rest)})
		require.NoError(a, err)
	}
}

func (a *application) save(events ...orisun.PreparedEvent) (string, int64, error) {
	return a.saver.SavePrepared(a.Context(), events, a.boundary, nil)
}

// send checks one outcome. A refused save must store nothing.
func (a *application) send(want bool, events ...orisun.PreparedEvent) {
	a.Helper()
	before := a.latestPosition()
	_, _, err := a.save(events...)
	if !want {
		require.Equal(a, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%v: %v", events, err)
		require.Equal(a, before, a.latestPosition())
		a.refused++
		return
	}
	require.NoError(a, err, "%v", events)
	a.accepted++
}

func (a *application) latestPosition() orisun.Position {
	events, err := a.reader.GetBatch(a.Context(), &orisun.GetEventsRequest{Boundary: a.boundary, Count: 1, Direction: orisun.Direction_DESC})
	require.NoError(a, err)
	if len(events) == 0 {
		return orisun.NotExistsPosition()
	}
	return orisun.Position{CommitPosition: events[0].CommitPosition, PreparePosition: events[0].PreparePosition}
}

// Ledger posts random journals and compares every outcome with plain
// bookkeeping. The boundary must be empty.
func Ledger(t *testing.T, saver orisun.EventsSaver, reader orisun.EventsRetriever, boundary string, seed int64) {
	t.Helper()
	a := &application{T: t, saver: saver, reader: reader, boundary: boundary, rng: rand.New(rand.NewSource(seed))}
	a.start(LedgerRules)
	bank := Bank{}
	for _, account := range []string{"bank", "a", "b", "c"} {
		a.send(true, OpenAccount(account))
	}
	a.send(false, OpenAccount("a"))
	start, bank := bank.Post("start", Line{Account: "bank", Debit: 60}, Line{Account: "a", Credit: 20}, Line{Account: "b", Credit: 20}, Line{Account: "c", Credit: 20})
	a.send(true, start...)
	a.send(false, start...)
	unknown, _ := bank.Move("x", "bank", "unknown", 1)
	a.send(false, unknown...)

	for journal := range 250 {
		var lines []Line
		change := map[string]int{}
		valid, total := true, 0
		add := func(account string, debit, credit int) {
			lines = append(lines, Line{account, debit, credit})
			change[account] += credit - debit
			total += credit - debit
			valid = valid && debit >= 0 && credit >= 0
		}
		for range 1 + a.rng.Intn(4) {
			amount, account := a.rng.Intn(26), string(rune('a'+a.rng.Intn(3)))
			if a.rng.Intn(2) == 0 {
				add(account, amount, 0)
			} else {
				add(account, 0, amount)
			}
		}
		if a.rng.Intn(100) < 85 {
			add([]string{"bank", "a", "b"}[a.rng.Intn(3)], max(total, 0), max(-total, 0))
		}
		if a.rng.Intn(10) == 0 {
			add("a", -1, -1)
		}
		valid = valid && total == 0
		for account, by := range change {
			valid = valid && (account == "bank" || by >= 0 || bank[account]+by >= 0)
		}
		a.rng.Shuffle(len(lines), func(i, j int) { lines[i], lines[j] = lines[j], lines[i] })
		known := maps.Clone(bank)
		if a.rng.Intn(8) == 0 {
			known[lines[0].Account]++ // a caller whose view of the balance is wrong
			valid = false
		}
		events, next := known.Post(fmt.Sprint(journal), lines...)
		a.send(valid, events...)
		if valid {
			bank = next
		}
	}
	require.Greater(t, min(a.accepted, a.refused), 60)
}

// LoanRepayments runs random repayment steps by two people and compares every
// outcome with a plain state machine. The boundary must be empty.
func LoanRepayments(t *testing.T, saver orisun.EventsSaver, reader orisun.EventsRetriever, boundary string, seed int64) {
	t.Helper()
	a := &application{T: t, saver: saver, reader: reader, boundary: boundary, rng: rand.New(rand.NewSource(seed))}
	a.start(LoanRules)
	const loans = 6
	type debt struct{ interest, principal int }
	debts := map[string]*debt{}
	for i := range loans {
		loan := fmt.Sprintf("loan-%d", i)
		debts[loan] = &debt{9, 100}
		started := prepared("LoanStarted", map[string]any{"loan": loan, "principal": "100", "interest": "9"})
		a.send(true, started)
		a.send(false, started)
	}
	a.send(true, prepared("LoanSettled", map[string]any{"loan": "loan-0", "reason": "written off"}))
	type proposal struct {
		loan, by, stage string
		amount          int
	}
	proposals := map[string]*proposal{}
	var ids []string
	settled := 0
	steps := []struct {
		stage   string
		from    []string
		byMaker bool
	}{
		{"Submitted", []string{"Proposed"}, true},
		{"Submitted", []string{"Proposed"}, true},
		{"Cancelled", []string{"Proposed", "Submitted"}, true},
		{"Rejected", []string{"Submitted"}, false},
		{"Authorized", []string{"Submitted"}, false},
		{"Authorized", []string{"Submitted"}, false},
	}
	for range 900 {
		by := []string{"ann", "bob"}[a.rng.Intn(2)]
		if len(ids) == 0 || a.rng.Intn(10) < 3 {
			loan := fmt.Sprintf("loan-%d", a.rng.Intn(loans+1))
			owed := 0
			if d := debts[loan]; d != nil {
				owed = d.interest + d.principal
			}
			amount := a.rng.Intn(60)
			if a.rng.Intn(2) == 0 {
				amount = owed
			}
			id := fmt.Sprintf("proposal-%d", len(ids)-a.rng.Intn(2))
			want := debts[loan] != nil && amount > 0 && amount <= owed && proposals[id] == nil
			for _, other := range proposals {
				want = want && (other.loan != loan || !slices.Contains([]string{"Proposed", "Submitted", "Authorized"}, other.stage))
			}
			a.send(want, prepared("LoanRepaymentProposed", map[string]any{"proposal": id, "loan": loan, "amount": fmt.Sprint(amount), "by": by}))
			if want {
				proposals[id], ids = &proposal{loan: loan, by: by, stage: "Proposed", amount: amount}, append(ids, id)
			}
			continue
		}
		id := ids[max(0, len(ids)-1-a.rng.Intn(loans))]
		current := proposals[id]
		if a.rng.Intn(4) == 0 {
			d := debts[current.loan]
			toInterest := min(current.amount, d.interest)
			next := debt{d.interest - toInterest, d.principal - (current.amount - toInterest)}
			stated, want := next, current.stage == "Authorized"
			if a.rng.Intn(4) == 0 {
				stated.principal, want = stated.principal+1, false
			}
			used := prepared("LoanRepaymentUsed", map[string]any{"proposal": id, "loan": current.loan, "by": by})
			repaid := prepared("LoanRepaid", map[string]any{"proposal": id, "loan": current.loan, "interest": fmt.Sprint(stated.interest), "principal": fmt.Sprint(stated.principal)})
			a.send(false, repaid) // the repayment must be used first, and only once
			paid := next.interest+next.principal == 0
			if want && !paid {
				a.send(false, used, repaid, prepared("LoanSettled", map[string]any{"loan": current.loan}))
			}
			events := []orisun.PreparedEvent{used, repaid}
			if paid {
				events = append(events, prepared("LoanSettled", map[string]any{"loan": current.loan}))
			}
			a.send(want, events...)
			if want {
				current.stage, *d = "Used", next
				if paid {
					settled++
				}
			}
			continue
		}
		step := steps[a.rng.Intn(len(steps))]
		fields := map[string]any{"proposal": id, "loan": current.loan, "by": by}
		want := slices.Contains(step.from, current.stage) && (current.by == by) == step.byMaker
		if a.rng.Intn(10) == 0 {
			fields["loan"], want = "loan-x", false
		}
		a.send(want, prepared("LoanRepayment"+step.stage, fields))
		if want {
			current.stage = step.stage
		}
	}
	require.Greater(t, min(a.accepted, a.refused), 60)
	require.Positive(t, settled)
}
