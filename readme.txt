===========================================================
BMDS2013 Data Engineering Assignment – readme.txt
===========================================================

Team Reference: G4-2
Submission Date: 

-----------------------------------------------------------
1. Project Title:
-----------------------------------------------------------
Financial Transactions Fraud Signals

-----------------------------------------------------------
2. Project Folder Structure: 
-----------------------------------------------------------
│
├── requirements.txt
├── readme.txt
├── main.py
│
├── ingestion/
│   ├── producer.py        
│   ├── consumer.py        
│   └── etc.py         
│
├── processing/
│   ├── some_stream_processor.py                
│   ├── some_batch_processor.py
│   └── etc.py 
│
├── storage/
│   ├── mongodb_repository.py        
│   ├── neo4j_repository.py       
│   └── etc.py  
│
├── utils/
│   ├── some_file.py                
│   └── another_file.py 
│
└── tests/
    ├── some_test.ipynb                
    └── another_test.ipynb 


    
-----------------------------------------------------------
3. Setup Instructions:
-----------------------------------------------------------
3.1 Install dependencies:
    $ pip install -r requirements.txt

3.2 Prepare the data 
    // Provide instructions here

3.3 Start the necessary services . . .

3.4 Run the demo:
    // Provide instructions here
