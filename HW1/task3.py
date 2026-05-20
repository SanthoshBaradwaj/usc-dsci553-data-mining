from audioop import avg
import sys
import json
import time
from pyspark import SparkContext, SparkConf
from operator import add




'''
In task3, you are asked to explore two datasets together containing review information
(test_review.json) and business information (business.json) and write a program to answer the following
questions:
A. What are the average stars for each city? (1 point)
1. (DO NOT use the stars information in the business file).
2. (DO NOT discard records with empty “city” field prior to aggregation).
B. You are required to compare the execution time of using two methods to print top 10 cities with
highest stars. Please note that this task – (Task 3(B)) is not graded. You will get full points only if you
implement the logic to generate the output file required for this task.
1. You should store the execution time (start from loading the file) in the json file with tag “m1”
and “m2”.
2. Additionally, add a “reason” field and provide a hard-coded explanation for the observed
execution times.
Method1: Collect all the data, sort in python, and then print the first 10 cities
Method2: Sort in Spark, take the first 10 cities, and then print these 10 cities
'''

review_path = sys.argv[1]
business_path = sys.argv[2]
out_path = sys.argv[3]
out_path1 = sys.argv[4]

st = time.time()
sc = SparkContext.getOrCreate()
review_dat = sc.textFile(review_path).map(lambda x:json.loads(x))
business_dat = sc.textFile(business_path).map(lambda x:json.loads(x))

# Take only the required column
review_dat = review_dat.map(lambda key: [key['business_id'],key['stars']])
business_dat = business_dat.map(lambda key: [key['business_id'],key['city']])

# Combine both RDD based on business_id column
comb_dat = review_dat.join(business_dat).filter(lambda key:key[1][1]!='')

# Part a
# 1st Map -> (city,(stars,1)), reduce by key -> (city,(sum of stars,sum of overall count it has been reviewed)) -> 2nd map -> (city,avg star)
avg_star = comb_dat.map(lambda key: (key[1][1],(key[1][0],1))).reduceByKey(lambda x,x1: (x[0]+x1[0],x[1]+x1[1])).mapValues(lambda key:key[0]/key[1])
avg_star_sorted = avg_star.sortBy(lambda key:key[0]).sortBy(lambda key:key[1],ascending=False).take(10)
for i in avg_star_sorted:
    print(i)
ed = time.time()
m2 = ed-st

avg_star_sorted = avg_star.sortBy(lambda key:key[0]).sortBy(lambda key:key[1],ascending=False).collect()
# Get the file output in the right format
with open(out_path,'w') as f:
    f.write('city,stars\n')
    for i in range(len(avg_star_sorted)):
        if i<len(avg_star_sorted)-1:
            f.write(f"{avg_star_sorted[i][0]},{avg_star_sorted[i][1]}\n")
        else:
            f.write(f"{avg_star_sorted[i][0]},{avg_star_sorted[i][1]}")

f.close()

# Part b
st1 = time.time()
sc = SparkContext.getOrCreate()
review_dat = sc.textFile(review_path).map(lambda x:json.loads(x))
business_dat = sc.textFile(business_path).map(lambda x:json.loads(x))

# Take only the required column
review_dat = review_dat.map(lambda key: [key['business_id'],key['stars']])
business_dat = business_dat.map(lambda key: [key['business_id'],key['city']])

# Combine both RDD based on business_id column
comb_dat = review_dat.join(business_dat).filter(lambda key:key[1][1]!='')
avg_star = comb_dat.map(lambda key: (key[1][1],(key[1][0],1))).reduceByKey(lambda x,x1: (x[0]+x1[0],x[1]+x1[1])).mapValues(lambda key:key[0]/key[1]).collect()

# Sort using python
avg_star.sort(key=lambda z:z[0])
avg_star.sort(key=lambda z:z[1],reverse=True)

for i in range(10):
    print(avg_star[i])
ed1 = time.time()
m1 = ed1-st1

res_dic = {}
res_dic['m1'] = m1
res_dic['m2'] = m2
res_dic['reason'] = 'Spark sorting is slower than python sorting as spark does sorting using map and reduce functions which involves a lot of shuffle calls across various nodes that the data is held in which is very time expensive thereby leading to slower sorting in spark than python.'

# Output results
with open(out_path1,'w') as f:
    json.dump(res_dic,f)

f.close()