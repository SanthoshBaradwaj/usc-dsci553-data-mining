from pyspark.context import SparkContext
import sys
import time
from operator import add
import json 


sc = SparkContext.getOrCreate()
dat = sc.textFile(sys.argv[1])
json_dat = dat.map(lambda x:json.loads(x))
num_part = int(sys.argv[3])



st = time.time()

num_partition = dat.getNumPartitions()
num_items = dat.glom().map(len).collect()
pt_f = json_dat.map(lambda key: [key['business_id'],1]).reduceByKey(add).takeOrdered(10,key=lambda x:[-x[1],x[0]])

for i in range(len(pt_f)):
    pt_f[i] = list(pt_f[i])

ed = time.time()



st1 = time.time()


custom_dat = json_dat.map(lambda key: (key['business_id'], 1))
custom_dat = custom_dat.partitionBy(num_part)
cust_num_partition = custom_dat.getNumPartitions()
cust_num_items = custom_dat.glom().map(len).collect()

cust_pt_f = custom_dat.reduceByKey(add).takeOrdered(10,key=lambda x:(-x[1],x[0]))

for i in range(len(cust_pt_f)):
    cust_pt_f[i] = list(cust_pt_f[i])

ed1 = time.time()

res_dict = {}


res_dict['default'] = {
    'n_partition': num_partition,
    'n_items': num_items,
    'exe_time': ed-st
}

res_dict['customized'] = {
    'n_partition': cust_num_partition,
    'n_items': cust_num_items,
    'exe_time': ed1-st1
}

with open(sys.argv[2],'w') as out_path:
    json.dump(res_dict,out_path)

out_path.close()