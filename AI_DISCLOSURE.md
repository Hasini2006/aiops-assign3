# AI Usage 

- I used ChatGPT to understand Ray and Spark and to clear my doubts about both frameworks.
- I used ChatGPT to understand the full pipeline that had to be done for the assignment.
- I used ChatGPT and Claude to understand why the Ray pipeline was taking more time and crashing because of the VM memory limit.
- Based on this, I changed the Ray pipeline to avoid unnecessary shuffling of data, which reduced the memory usage and allowed the pipeline to run successfully.
- I used ChatGPT to understand the Spark and Ray Data processing scripts and the different steps in the pipeline.
- I used Claude to understand the Linux commands required to set up the Spark and Ray clusters. I then ran the commands manually and set up the clusters myself.
- I did not use AI to generate the performance numbers. All execution times, CPU usage and memory usage reported in this assignment were obtained by running the programs myself.
- I manually checked the Spark Master UI and Ray Dashboard to verify the cluster setup and worker configuration.
- I wrote README.md using claudes help by telling it my requirements step by step.

## Performance Tuning Note

I initially faced memory problems while running the Ray pipeline. The Ray job was using a large amount of memory during shuffle operations and eventually crashed because of the VM memory limit.

I used ChatGPT and Claude to understand the reason for this problem. Based on the explanation, I changed the Ray implementation to avoid the unnecessary shuffle and process the monthly files separately.

I then ran the modified code myself and used the actual execution time and resource usage from that run in the report.