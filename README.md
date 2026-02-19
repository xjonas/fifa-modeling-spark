## AI Systems and Toolchains Project - FIFA Players

### Authors: 
- Jonas Greinwald - jgreinwa
- Nima Pourafzal - npourafz

### Video 
- Find the videos under these links:
- Local Machine Walktrough: https://cmu.box.com/s/aw8kus9lso5f320ygvnywe1bpljypce3
- Google Cloud walktrough: https://cmu.app.box.com/s/tocreat5hwailkq3s142uulrrqcfmskd

### How to run the project:
1) Create a virtual environment that is able to run a jupyter notebook. Install required packages from **requirements.txt** - You should be able to run the spark connection as is. If not, you may need to change the IP address in this section.:
``` 
conf = pyspark.SparkConf() \
    .set('spark.driver.host','127.0.0.1') \
    .setAppName(appName) \
    .setMaster(master)
``` 
2) Clone the repository - make sure to have all files in the same folders - your structure should look like this: 
```
Project/
│   README.md
│   project-create-db.sql
│   project-1.ipynb
│   project-1-cloud.ipynb
│   consumer.py
│   producer.py
│   players_22.csv
│   cmu-class.json # you have to provide your own Google Cloud credentials JSON file here
│   requirements.txt
└───data/
    │   female_players_16.csv
    ...
└───screenshots_recordings/
``` 
3) Set up a PostgreSQL database and run the SQL script **t1-project-create-db.sql** within a schema named **fifa**. Make sure the database is running all the time while you run the notebook.
4) Make sure to have the PostgreSQL JDBC driver available for Spark and the file is in the JARs folder of your Spark installation
5) Adjust the following connection parameters in notebook cell 4 according to your PostgreSQL database
```
   db_properties = {
   "user": "postgres",
   "password": "postgres",
   "url": "jdbc:postgresql://localhost:5432/postgres",
   "table": "fifa.players",
   "driver": "org.postgresql.Driver"
   }
```
6) Change any variables in the notebook cells as needed, indicated by # CHANGE HERE IF NEEDED - see further explanation below
7) Run the Jupyter notebook **project-1.ipynb** step by step to complete Task I, II, and III
8) To run Task II, Question 5, you need to set up a Kafka container in docker and a YouTube Data API key. Make sure have that set up and run the container. For this download the YouTube API json and place it in the same directory as the python scripts. Install confluent_kafka google-api-python-client streamlit via pip 
9) Set up a Kafka topic named **fifa_topic** in your Kafka broker. We used locally hosted Confluent https://docs.confluent.io/platform/current/get-started/platform-quickstart.html and opened the dashboard at http://localhost:9021/home/clusters (this may differ if you use another method) - refer to the confluent docs for more information
10) In the **t2-q5-producer.py** file, change the following variables according to your setup - indicated by # CHANGE HERE IF NEEDED 
```
BROKER = 'localhost:9092'  # Change this to your Kafka broker address
TOPIC = 'fifa_topic'  # Replace with your Kafka topic (name)
os.environ["GOOGLE_APPLICATION_CREDENTIALS"]="cmu-class.json" # Path to your Google Cloud credentials JSON file
```
11) And in the **t2-q5-consumer.py** file change:
```
BROKER = 'localhost:9092'
GROUP_ID = 'analytics'
TOPIC = 'fifa_topic'
```
12) First run the producer script to fetch YouTube comments - this is a 5 minute feed so let that run while you start the consumer (you may start both from the terminal or trough your IDE Start Button like in the video, but make sure both are running simultaneously to)
13) Then run the consumer script to process the comments - see the outputs in the terminal
14) Deploy the notebook **project-1-cloud.ipynb** to the cloud - see Task IV below for more details
### Task-I: Build and populate necessary tables
- Ingest the data from all years (Male: 2015 - 2022, Female: 2016 - 2022) into a single PostgreSQL table named "players" within schema "fifa".
- See steps above and the SQL script to create the table at **t1-project-create-db.sql**

**Features/Columns:**
- Note that we are not ingesting every column from the raw FIFA dataset into our database since those were redundant and not neccessary for this analysis or ML modelling task to save storage and compute cost. The "dropped" columns included: sofifa_id, player_url, short_name, wage_eur, dob (date of birth), club_team_id, league_name, league_level, club_jersey_number, club_loaned_from, club_joined, nationality_id, nation_team_id, nation_jersey_number, real_face, release_clause_eur, player_face_url, club_logo_url, club_flag_url, nation_logo_url, nation_flag_url, ls, rs, st, lw, lf, cf, rf, rw, lam, cam, ram, lm, rcm, cm, cam, rcm, rm, lwb, ldm, rwb, rdm, cdm, lb, lcb, cb, rcb, rb, gk
- We are using the following features in our analysis.
- gender: this represents the player's gender
- name: this represents the player's name
- overall: this is the player's overall rating in the game
- value: this is the player's value in euros in real life
- age: this is the player's age 
- height: this is the player's height in cm
- weight: this is the player's weight in kg
- club: this is the player's current club 
- club_position: this is the player's club position
- contract: this is the year until which the player's club contract is valid
- nationality: this is the player's nationality
- nation_position: this is the player's national team position
- preferred_foot: this is the player's preferred foot
- weak_foot: this is the player's weak foot rating
- skill_moves: this is the player's skill moves rating
- international_reputation: this is the player's international reputation rating
- work_rate: this is the player's work rate in the game
- body_type: this is the player's body type in the game
- player_tags: this represents the player's tags in the game
- player_traits: this represents the player's traits in the game
- pace: this is the player's overall pace rating
- shooting: this is the player's overall shooting rating
- passing: this is the player's overall passing rating
- dribbling: this is the player's overall dribbling rating
- defending: this is the player's overall defending rating
- physic: this is the player's overall physical rating
- attacking_crossing: this is the player's attacking crossing rating
- attacking_finishing: this is the player's attacking finishing rating
- attacking_heading_accuracy: this is the player's attacking heading accuracy rating
- attacking_short_passing: this is the player's attacking short passing rating
- attacking_volleys: this is the player's attacking volleys rating
- skill_dribbling: this is the player's dribbling skill rating
- skill_curve: this is the player's curve skill rating
- skill_fk_accuracy: this is the player's free kick accuracy skill rating
- skill_long_passing: this is the player's long passing skill rating
- skill_ball_control: this is the player's ball control skill rating
- movement_acceleration: this is the player's acceleration rating
- movement_sprint_speed: this is the player's sprint speed rating
- movement_agility: this is the player's agility rating
- movement_reactions: this is the player's reactions rating
- movement_balance: this is the player's balance rating
- power_shot_power: this is the player's shot power rating
- power_jumping: this is the player's jumping rating
- power_stamina: this is the player's stamina rating
- power_strength: this is the player's strength rating
- power_long_shots: this is the player's long shots rating
- mentality_aggression: this is the player's aggression rating
- mentality_interceptions: this is the player's interceptions rating
- mentality_positioning: this is the player's positioning rating
- mentality_vision: this is the player's vision rating
- mentality_penalties: this is the player's penalties rating
- mentality_composure: this is the player's composure rating
- defending_marking_awareness: this is the player's marking awareness rating
- defending_standing_tackle: this is the player's standing tackle rating
- defending_sliding_tackle: this is the player's sliding tackle rating
- goalkeeping_diving: this is the goalkeeper's diving rating
- goalkeeping_handling: this is the goalkeeper's handling rating
- goalkeeping_kicking: this is the goalkeeper's kicking rating
- goalkeeping_positioning: this is the goalkeeper's positioning rating
- goalkeeping_reflexes: this is the goalkeeper's reflexes rating
- goalkeeping_speed: this is the goalkeeper's speed rating
- year: this is the year in which all of the previous features occur in


**In this specific case, would it be better to use a NoSQL database (e.g., Neo4J) instead of
  a PostgreSQL?**

**Answer:** PostgreSQL is the best choice for this project because the data is structured and relational in nature - a tabular csv file that already comes in table form with named columns and rows. Furthermore, our tasks requires us to perform filters, sorts, aggregations and other similar queries that SQL handles efficiently. Neo4J would be more suited if we were looking at complex relationships and related graph operations, which we are not.
### Task-II: Conduct analytics on dataset
- For 1-4 see explanation of the implementation in the notebook cells indicated below.
1) In Year X, what were the Y clubs that had the highest number of players with contracts
  ending in year Z (or after)? 
- **Input parameters X, Y, Z** In Year X, what were the Y clubs that had the highest number of players with contracts ending in year Z (or after)? -> See notebook cell 10 # CHANGE HERE IF NEEDED
2) List the X clubs with the highest (or lowest) average player age for a given year Y. 
- **Input parameters X, Y, highest toggle** List the X clubs with the highest (or lowest) average player age for a given year Y and ability to choose if they want the highest
  average age or the lowest average age. -> See notebook cell 13 # CHANGE HERE IF NEEDED
3) What is the most popular nationality in the dataset for each year?
4) Show a histogram of player nationalities across all years.
5) Among the available players in the Male 2022 player dataset, identify which player is
   most popular in YouTube video comments. (See separate python files: **t2-q5consumer.py** and **t2-q5-producer.py**)
   - Producer: It fetches recent YouTube videos related to FIFA World Cup and soccer using the YouTube Data API, retrieves the top 100 most relevant comments from each video, and streams them to a Kafka topic. The producer runs continuously, processing one video every 30 seconds. For each video, it extracts comment metadata (author, text, like count, and publication date) and publishes individual comments to Kafka using the comment text as the key and the like count as the value.
   - Consumer: The consumer first uses Spark to extract the short_name column the players_22.csv file. containing FIFA player names and creates a list with lowercase versions to enable case-insensitive name matching in comments. The consumer continuously polls the Kafka topic for new messages. Each message contains a YouTube comment as the key and its like count as the value. For every incoming comment, the system: 1) Converts the comment text to lowercase for matching, 2) Searches for any player name mentioned in the comment 3) When a match is found, accumulates likes for that player (adding the amount of likes from the comment to the player's total), 4) Maintains a dictionary (total_likes) tracking total accumulated likes per player, 5) After processing each comment, if a player name was detected, the consumer identifies and displays the current "leader" - the player with the highest accumulated like count across all processed comments.
   - We opted for short_name since these are more likely to occur than long_names in the comments. We did not strip it since some players have names that would be the same as common words like "will" "in" "the" - so we keep the full short_name to avoid false positives even though it might miss some mentions.
   - We define "most popular" as a measure of how frequently a player name is mentioned in YouTube comments across all videos AND the highest total likes from those comments - this shows popularity more nuanced than solely counting how frequently a name appears. For example, if Player A is mentioned in 10 comments with a total of 50 likes, and Player B is mentioned in 5 comments with a total of 1000 likes, Player B would be considered more popular due to higher total likes despite fewer mentions.

### Task-III: Machine Learning Modeling
Predict the overall value for each player based on their skillset.

**1) Preprocessing:**
- In this step we did not build a Pipeline, but rather did all preprocessing steps manually in the notebook. This is because we only have a single dataset and do not need to apply the same preprocessing steps to multiple datasets.
- We dropped irrelevant columns at the beginning. This includes columns that are not part of a player's skillset - so also age, height, weight, body type
- We did not drop any other rows and since we have only a few columns with nulls
- All records with NULLs in pace, shooting, passing, dribbling, defending, physic columns are goalkeepers. That is why they all have the same amount of NULL. We opted to keep those and impute them with and average value since if all of them have the same value it shouldn't affect the model too much. We don't set it to zero because that might skew the data too much towards lower values and from our domain knowledge those stats are not zero for goalkeepers even though they are not that relevant for them. 
- We drop goalkeeping_speed completely since it has more than 50% nulls and even though it's a useful stat for goalkeepers it's irrelevant for outfield players. If we would impute it or set it to zero for all outfield players it might skew the model too much. Deleting it is fine since overall goalkeeper value is already covered by other goalkeeping attributes.
- Even though work rate has an order like Low/Low < High/High we treat it as nominal since it consists attacking and defending. E.g. High/Low is not necessarily higher than Low/High. Also since we use a variety of models that might not be able to handle ordinals well, we treat them as nominal to be safe and thus we are able to compare the models better and which does best.
- Outlier handling: We don't want to remove too many rows so we keep rows with 4 or fewer outliers; also some models we are not that sensitive to outliers so we can keep some - 4 is a good compromise
- Some features are highly correlated - we drop some of those to reduce multicollinearity and were correlated over 80%. For this we look at correlation matrix and drop features that are highly correlated with others but not that relevant for predicting overall value. We dropped that feature from a pair which had a lower correlation with overall value.
- We used an "automatic correlation screener" (see script). However, from the list we could also identify "double drops/redundant drops" so we keep some. These are features identified as drops only due to correlation with another feature that is also dropped. So we can keep one of them to retain more information.

**2) Modeling:**
- We splitted the data before scaling the features to avoid data leakage. Otherwise the scaler would learn from the whole dataset including test data. Also we fitted scaler on train only and applied to all splits after - again to avoid data leakage. We split the data into 70% train, 15% Validation, and 15% test set.
- We used StandardScaler to scale the features since most models perform better with scaled data. We dont scale the target variable "overall" since the data is not really skewed.
- We stream the data using mosaic-streaming and use it later for training the Neural Nets with torch - For the other models we train directly with Spark dataframes since the dataset is not that big and can fit into memory.
- We used 4 different models: 1 Deep Neural Network with PyTorch, 1 Shallow Neural Network with PyTorch, 1 Random Forest Tree Regressor from SparkML, and 1 Linear Regression model from SparkML. See reasoning for that below under 3) Model Evalution and Discussion
- Since overall value has a range of roughly 40-95 we used RMSE and Mean Absolute Error (MAE) as metrics. E.g. an MAE of 3 means on average our predictions are off by 3 overall points.
1) Shallow Neural Network:
- Input layer with 34 neurons (1 for each feature)
- 1 Hidden layer with 64 neurons and ReLU activation
- Output layer with 1 neuron (predicting overall value)
- We tuned with the following hyperparameters: learning rate, batch size, number of epochs, and regularization parameter (weight decay)
```
lr = 7e-4
batch_size = 64
N_epochs = 10
weight_decay=2e-4
```
- The best model achieved an RMSE of 6.987 and MAE of 5.553 on the test set.
2) Deep Neural Network:
- Input layer with 34 neurons (1 for each feature)
- 7 Hidden layers with 128 neurons and ReLU activation
- Output layer with 1 neuron (predicting overall value)
- We tuned with the following hyperparameters: learning rate, batch size, number of epochs, and regularization parameter (weight decay)
```
lr = 5e-4
batch_size = 64
N_epochs = 8
weight_decay=0
```
- The best model achieved an RMSE of 6.915 and MAE of 5.503 on the test set.
3) Random Forest Regressor:
- From the run with standard hyperparameters (20 trees, max depth 5) we got an RMSE of 2.403 and MAE of 1.861 on the test set.
- We used the following hyperparameter grid for tuning. We varied number of trees and max depth, so rather basic hyperparameters. This is because our results with standard hyperparameters were already quite good and we don't want to waste too much compute time. Also Random Forests are not that sensitive to hyperparameters so basic tuning is sufficient.
```
  param_grid_rf = ParamGridBuilder() \
    .addGrid(rf.numTrees, [5, 10, 20]) \
    .addGrid(rf.maxDepth, [3, 5, 10, 15]) \
    .build()
```
- The best model had 30 trees and a max depth of 15. On the test set it achieved an RMSE of 1.586 and MAE of 1.207, thus improving over the standard model.
4) Linear Regression:
- From the run with standard hyperparameters (100 iterations, no regularization) we got an RMSE of 2.655 and MAE of 2.089 on the test set. Thus, on average our predictions are off by roughly 2 overall points which is already quite good.
- We used the following hyperparameter grid for tuning. Since the model yields already good results with standard parameters we used regularization parameter and max iterations for tuning.
```
   param_grid_lr = (
   ParamGridBuilder()
   .addGrid(lr.regParam, [0.0, 0.01, 0.1, 1.0])
   .addGrid(lr.maxIter, [50, 100, 200, 300])
   .build()
   )
```
- The best model had a regularization parameter of 0.00 and max iterations of 50. On the test set it achieved the same RMSE of 2.655 and MAE of 2.089 as the standard model.

**3) Discussion and Model Evalution:**
1) **Choice of models:**
Linear Regression is a simple and interpretable model that serves as a good baseline. Random Forest is a more complex ensemble model that can also capture non-linear relationships. The Shallow Neural Network allows us to explore the capabilities of more complex models with a simple architecture, while the Deep Neural Network tests the limits of deep learning on this dataset. By comparing a linear regression with more complex models, we can assess whether the added complexity leads to significant performance improvements. Also we wanted to see how well deep learning performs on this "simple" tabular data compared to traditional ML models. By comparing linear and non-linear models we can see how complex the relationships in the data are. If linear regression performs well, it suggests that the relationships are mostly linear. If non-linear models outperform it significantly, it indicates more complex interactions between features.


2) **Impact of tunable Parameters:**
- Linear Regression:
  - Regularization Parameter: This generally helps to prevent overfitting by penalizing large coefficients. We found that a regularization parameter of 0.0 worked best, indicating that the model did not benefit from regularization in this case. Increasing the regularization parameter led to higher MAE and RMSE, indicating slight underfitting.
  - Max Iterations: More iterations allow the model to converge better. However, we observed that increasing the number of iterations beyond 50 did not significantly improve performance, as MAE and RMSE remained stable and did not decrease further.
- Random Forest Regressor:
  - Number of Trees: More trees improved performance - see grid results - but also increased computation time. We found that increasing the number of trees generally improved performance up to a point, after which the gains were marginal and MAE and RMSE stabilized/converged.
  - Max Depth: Deeper trees can capture more complex patterns but may lead to overfitting. We observed that a moderate max depth provided the best balance between bias and variance and found that 15 was optimal in our case - everthing above led to overfitting, so MAE and RMSE increased again.

For both Shallow and Deep Neural Network we varied the the hyperparamters as follwing (see impact below): 1) Batch Size: Started from 32 and increased to 256 on fixed other hyperparams, 2) fixed epoch number of 15, 3) Learning rate: started from 1e-2 unitil 1e-5 and to find the best range and tuned further, 4) Weight Decay/Regularization: Started from zero and went to 1e-2 and identified the region to tune further 5) Found best LR and Reg and Batch size -> tuned epochs further to save compute and ensure no overfit after

- Shallow Neural Network:
  - Learning Rate: We found that a increasing the learning rate too much (e.g > 1e-3) led to unstable and "oscillating" training and higher MAE and RMSE, a lower LR also in higher and non-convergence. A learning rate of 7e-4 provided a good balance between convergence speed and stability
  - Batch Size: Larger batch sizes led to faster training but slightly worse generalization. We found that a batch size of 64 provided a good trade-off between training speed and model performance, yielding lower MAE and RMSE on the validation set. When increasing the batch size further, we observed a slight increase in MAE and RMSE, indicating worse generalization. A batch size of 32 also resulted in slightly worsened MAE and RMSE for the LR and Reg combination. 
  - Number of Epochs: More epochs allowed the model to learn better, but too many led to overfitting. We found that training for 10 epochs provided sufficient learning without overfitting, as indicated by stable MAE and RMSE on the validation set. Training for more epochs led to increased MAE and RMSE, indicating overfitting.
  - Weight Decay: This helped to regularize the model and prevent overfitting. A weight decay of 2e-4 worked best, as it reduced MAE and RMSE on the validation set. Higher weight decay values led to underfitting, resulting in increased MAE and RMSE. Lower values in slightly increased values.
- Deep Neural Network:
  - Learning Rate: Similar to the shallow network, a moderate learning rate of 5e-4 provided the best results. Higher learning rates led to unstable training and higher MAE and RMSE, lower rates resulted in spikes and non-convergence for 15 epochs
  - Batch Size: We started with a batch size of 64 again as it provided a good balance between training speed and performance. Larger batch sizes resulted in slightly higher MAE and RMSE for same LR and Reg.
  - Number of Epochs: Training for 8 epochs was sufficient for convergence without overfitting. More epochs led to increased MAE and RMSE at the end, indicating overfitting.
  - Weight Decay: Interestingly, no weight decay (0) worked best for the deep network, suggesting that the model benefited from its full capacity. Higher weight decay values led to underfitting, resulting in increased MAE and RMSE.
3) **Comparison of Models:**
- Results Overview:
```
Linear Regression Test Results:
RMSE: 2.655
MAE: 2.089

Random Forest Test Results:
RMSE: 1.586
MAE: 1.207

Shallow Neural Network Test Results:
RMSE: 6.987
MAE: 5.553

Deep Neural Network Test Results:
RMSE: 6.918
MAE: 5.503
```
- The Random Forest Regressor outperformed all other models, achieving the lowest RMSE and MAE on the test set. The Linear Regression model performed reasonably well, serving as a solid baseline, but was outperformed by the Random Forest. Both Neural Network models significantly underperformed compared to the other two models, suggesting that they may not be well-suited for this particular tabular dataset or that further architectural adjustments are needed. However, the Deep Neural Network did perform slightly better than the Shallow Neural Network, indicating that increased depth provided some benefit, albeit limited in this case. The results suggest that for this dataset, that the underlying relationship between output and feature is simple it is approximately linear with modest interactionss. This makes sense since the overall rating of a player in FIFA is a direct (almost linear) function of the other "stats" - thus a quite simple relationship. Therefore, LR fits it directly; RF can approximate monotonic or piecewise-constant relations easily; an MLP’s extra flexibility isn’t needed and can hurt generalization. Overall, yielding an MAE of around 1.2 for RF means that on average our predictions are off by just 1.2 overall points which is quite good. 

### Task IV: Deploy your code to the Cloud
**Notebook Deployment**
To deploy the notebook code to the cloud, follow the steps in order (adapted from [6]):
1) Create a Google Dataproc cluster with Jupyter Notebook enabled and two worker nodes.
2) Follow the steps shown in the video demonstration to upload the data of interest and the PostgreSQL jar file to the Google Cloud staging bucket. 
3) Navigate to Jupyter Notebook and open up a terminal window in the cloud.
4) Run the following code in the terminal to install Docker in the cloud: apt-get install -y docker.io
5) After installation, run the following code to initiate a posgtgres container in the cloud: docker run --name postgres -e POSTGRES_PASSWORD=10023663 -p 5431:5432 -d postgres
6) Note that the port for this container is 5431 to avoid any potential interference with other postgres containers. Additionally, you may choose your own password. 
7) Run the following code to initiate PSQL context in the terminal: docker exec -it postgres psql -U postgres
8) Once you are typing in PSQL context, create a schema called “fifa”.
9) Following creation of the schema, copy and paste the SQL query found in **t1-project-create-db.sql** to create the data table of interest.
10) Once completed, exit out of PSQL context by pasting the following code: \q
11) Now that Docker has been created, run the following code to stop the postgres instance: docker stop postgres
12) To create a path for the VM to read the uploaded jar file, run the following code in the cloud terminal, but substitute in the name of your own specific staging bucket: gsutil cp gs://dataproc-staging-us-central1-862970378721-lsoflky8/postgresql-42.7.8.jar /usr/lib/spark/jars/
13) Now that the path has been created, run the following code in the cloud terminal to obtain your VM’s IP. Note that the IP of interest is the first one listed: hostname -I
14) MosaicML Streaming and PyTorch are needed to run the PyTorch code, so the next steps will guide you in how to install these for cloud deployment.
15) Run the following code in the cloud terminal to install MosaicML-Streaming: pip install mosaicml-streaming
16) Run the following code in the cloud terminal to install PyTorch: pip install torch
17) Steps 15 and 16 must be done for each worker as well at the root level. For clearer instructions on this, refer to the video demonstration
18) Lastly, re-initiate the Docker postgres instance by running the following code in the cloud terminal: docker start postgres
19) Everything has now been set up for the proper deployment of our code to the cloud. The code in the **project-1-cloud.ipynb** file can be run as is, with a couple of important notes. When initializing the JDBC connection, ensure that you substitute your own password and the VM IP address found in step 13. These changes are highlighted in the video demonstration.

### Citations:
[1] Apache Spark API SQL Reference - pyspark.sql.Column.cast (2025), https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.Column.cast.html, Last accessed 09-28-2025

[2] Apache Spark SQL API Reference - Built-in Functions (2025), https://spark.apache.org/docs/latest/api/sql/index.html#aggregate, Last accessed 09-28-2025

[3] PySpark Collect() – Retrieve data from DataFrame (2025), https://sparkbyexamples.com/pyspark/pyspark-collect/, Last accessed 09-28-2025

[4] Removing duplicates from rows based on specific columns in an RDD/Spark DataFrame (2015), https://stackoverflow.com/questions/30248221/removing-duplicates-from-rows-based-on-specific-columns-in-an-rdd-spark-datafram, Last accessed 09-28-2025

[5] Youtube API Documentation - search:list (2025), https://developers.google.com/youtube/v3/docs/search/list, Last accessed 09-28-2025

[6] Run Postgres in a Docker Container (2024), https://www.youtube.com/watch?v=Hs9Fh1fr5s8, Last accessed 11-08-2025
