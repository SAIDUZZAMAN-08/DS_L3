import threading 
import time 

TEXT = """distributed systems are fun
map reduce is a programming model
dryad generalizes map reduce into a dag
fun fun fun distributed computing"""

def vertex_read(_inputs):
    return TEXT.strip().split("\n")

def vertex_split(inputs):
    lines=inputs["read"]
    words=[]

    for line in lines:
        words.extend(line.split())
    return words

def vertex_group(inputs):
    words=inputs["split"]
    groups={}

    for w in words:
        groups.setdefault(w,[]).append(w)

    return groups

def vertex_count(inputs):
    groups=inputs["group"]

    return {word: len(bucket) for word,bucket in groups.items()}

def vertex_sort(inputs):
    counts=inputs["count"]

    return sorted(counts.items(), key=lambda kv: -kv[1])

def vertex_word_lengths(inputs):
    words = inputs["split"]
    time.sleep(0.2)  
    return sum(len(w) for w in words)/len(words)

DAG={
    "read": {"deps":[], "fn":vertex_read},
    "split": {"deps":["read"], "fn":vertex_split},
    "group": {"deps":["split"], "fn":vertex_group},
    "count": {"deps":["group"], "fn":vertex_count},
    "sort": {"deps":["count"], "fn":vertex_sort},
    "word_lengths": {"deps": ["split"], "fn": vertex_word_lengths},
}


def run_dag(dag):
    results={}
    threads={}
    lock=threading.Lock()

    def worker(name,node):
        for dep in node["deps"]:
            threads[dep].join()

        with lock:
            inputs={dep:results[dep] for dep in node["deps"]}

        start=time.time()
        results[name]=node["fn"](inputs)
        print(f"Vertex {name} finished in " f"{time.time()-start:.3f}s")

    for name ,node in dag.items():
        t=threading.Thread(target=worker,args=(name,node))
        threads[name]=t

    for t in threads.values():
        t.start()

    for t in threads.values():
        t.join()

    return results

def main():
    results=run_dag(DAG)
    print("\n[JOB MANAGER] FINAL OUTPUT (top word counts):")

    for word,count in results["sort"][:5]:
        print(f"{word:12s} {count}")
        
    print(f"\n[JOB MANAGER] average word length: {results['word_lengths']:.2f}")
    
    

if __name__== "__main__":
     main()

    



