from pyspark.context import SparkContext
import sys
from operator import add
import json 

sc = SparkContext.getOrCreate()
dat = sc.textFile(sys.argv[1])
json_dat = dat.map(lambda x:json.loads(x))

# A. The total number of reviews

pt_a = json_dat.count()

# B. The number of reviews in 2018

pt_b = json_dat.filter(lambda key: key['date'][0:4] == "2018").count()

# C. The number of distinct users who wrote reviews

pt_c = json_dat.map(lambda key: key['user_id']).distinct().count()

# D. The top 10 users who wrote the largest numbers of reviews and the number of reviews they wrote

# Map function to get count for each user (throw key value pair) and then reduce by key to get the count of they keys and then take the descending order of the count
pt_d = json_dat.map(lambda key: [key['user_id'],1]).reduceByKey(add).takeOrdered(10,key=lambda x:[-x[1],x[0]])

for i in range(len(pt_d)):
    pt_d[i] = list(pt_d[i])

# E. The number of distinct businesses that have been reviewed

pt_e = json_dat.map(lambda key: key['business_id']).distinct().count()

# F. The top 10 businesses that had the largest numbers of reviews and the number of reviews they had

# Map function to get count for each user (throw key,value pair) and then reduce by key to get the count of they keys and then take the descending order of the count
pt_f = json_dat.map(lambda key: [key['business_id'],1]).reduceByKey(add).takeOrdered(10,key=lambda x:[-x[1],x[0]])

for i in range(len(pt_f)):
    pt_f[i] = list(pt_f[i])

res = {
    'n_review': pt_a,
    'n_review_2018': pt_b,
    'n_user': pt_c,
    'top10_user': pt_d,
    'n_business': pt_e,
    'top10_business': pt_f
}

with open(sys.argv[2],'w') as out_path:
    json.dump(res,out_path)

out_path.close()