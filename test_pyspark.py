# n = int(input())
# arr= []

# for i in range(n):
#   x = float(input())
#   arr.append(x)

# mu = sum(arr)/n
# mu_r = round(mu,5)
# term1 = sum((ele - mu)**2 for ele in arr)
# sigma = (term1/n)**0.5
# sigma_r = round(sigma,5)
# print(f"average = {mu_r} sd = {sigma_r}")
# print(term1)
n = int(input())
arr = []
hold = []
for i in range(n):
  x = int(input())
  arr.append(x)
  
  
for i in range(n):  
  left = arr[(i - 1) % n] 
  right = arr[(i + 1) % n]
  if left > arr[i] and arr[i] < right:
    hold.append(i)

print(hold)