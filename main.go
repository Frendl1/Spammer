package main

import "sync"

type job func(in, out chan interface{})

func RunPipeline(in chan interface{}, jobs ...job) {
	prev := in

	for _, j := range jobs {
		out := make(chan interface{})

		go func(in, out chan interface{}, j job) {
			j(in, out)
			close(out)
		}(prev, out, j)

		prev = out
	}
}

func SelectUsers(in, out chan interface{}) {
	var wg sync.WaitGroup
	var mu sync.Mutex
	seenEmails := map[string]bool{}
	seenUsers := map[uint64]bool{}
		for v := range in {
			wg.Add(1)
			email := v.(string)
			if seenEmails[email] {
				continue
			}
				seenEmails[email] = true
				
				go func(email string) {
					defer wg.Done()
					user:= GetUser(email)
					mu.Lock()
					isNew := !seenUsers[user.ID]
					if isNew{
						seenUsers[user.ID] = true
					}
					mu.Unlock()
					if isNew {
						out <- user
					}	
				}(email)
			}
			wg.Wait()
			close(out)
		}


func main() {
	var in = make(chan interface{})
	go func(in chan interface{}) {
		for _, data := range emails {
			in <- data
		}
		close(in)
	}(in)

	RunPipeline(in)

}
