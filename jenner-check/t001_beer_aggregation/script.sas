/*==+====|====+====|====+====|====+====|====+====|====+====|====+====|====+====|
This is Bart Bronnenberg's IRI UPC-store-week -> brand-market-year aggregation
script (sas/bartbronnenberg/AggregationIRIDataSet.sas), adapted to run on
Jenner. The original reads the beer category directly from a DUA-licensed
IRI Academic Dataset mount (V:\AcademicDataBaseIRIFiveYears\... and
W:\DataIRI\...) via PROC IMPORT and infile-filevar indirection over several
external files. Since that data is restricted and not distributed with the
repo, the four external reads below (Attributes, Store2Market, time,
StoreDataRaw) are replaced with small inline DATALINES blocks shaped like the
real IRI extracts so the rest of the pipeline -- brand aggregation, feature/
display/price dummies, market rollups, market share/price/feature/display
ratios, and the lat/lon coordinate merge -- runs exactly as the author wrote
it. PROC EXPORT to .xls is swapped for a PROC PRINT of the final table so the
result is visible in the run log instead of a binary file.
====+====|====+====|====+====|====+====|====+====|====+====|====+====|====+===*/

/*I.A. From Sku to Brand -- mock stand-in for prod_beer.xls */
data Attributes;
    length L2 $8 L5 $20 SY $2 GE $4 VEND $6 ITEM $6;
    input L2 $ L5 $ SY $ GE $ VEND $ ITEM $ VOL_EQ;
    datalines;
BEER SamAdams       07 3218 012345 000111 1.00
BEER SamAdams       07 3218 012345 000112 1.00
BEER BudLight       07 3218 023456 000221 1.50
BEER BudLight       07 3218 023456 000222 1.50
BEER MillerLite     07 3218 034567 000331 1.00
BEER MillerLite     07 3218 034567 000332 1.00
BEER CoorsLight     07 3218 045678 000441 1.00
;
run;

data Sku2BrandTemp ; * reads merge fields SY...ITEM and transforms to numeric ;
	set Attributes ;
	if L2 EQ "" then delete ;
	BRAND = L5 ;
	SYt = input(SY,2.0) ; GEt = input(GE,4.0) ; VENDt = input(VEND,6.0) ;
    ITEMt = input(ITEM,6.0) ;
	drop SY GE VEND ITEM ;
data Sku2Brand ;
	set Sku2BrandTemp ;
	SY = SYt ;	GE = GEt ; VEND =VENDt ; ITEM = ITEMt ;
    keep BRAND SY GE VEND ITEM VOL_EQ ;
run ; /*NOTE - there are several informative fields about SKU attributes
               which are ignored here. Refer to the data release notes. */

/*I.B. From Store to Market -- mock stand-in for the 5 years of Delivery_Stores files */
data Store2Market ;
    input IRI_KEY OU $9-10 MARKET_NAME $21-45 OPEN ;
    datalines;
1001    GR          PHOENIX, AZ              18992
1002    GR          PHOENIX, AZ              18992
1003    GR          SEATTLE/TACOMA           18992
1004    GR          SEATTLE/TACOMA           18992
1005    GR          BOSTON                   18992
1006    GR          CHICAGO                  18992
1007    GR          CHICAGO                  18992
;
run ;
	* PLACEHOLDER FOR CHAIN DEFINITION ON CROSS-SECTION KEYS ;
proc sort data = Store2Market nodup ; * 5 YEAR JOINT SET OF UNIQUE STORES
    by IRI_KEY OPEN ;
run ;

/*I.C. From Week to Year -- mock stand-in for IRIweeks.xls */
data time;
    input WEEK;
    datalines;
1114
1115
1166
1167
1218
1219
;
run;

data Week2Year ;
	set time ;
	xldate = (WEEK-400)*7+31900 ; *FOR USE WITH WINDOWS EXCEL ;
	sasdate = (WEEK-400)*7+9984 ;
	dd = day(sasdate) ;
	mo = month(sasdate) ;
	yr = year(sasdate) ;
data Week2Year ;
    set Week2Year ;
    by yr mo;
    retain month ;
    if first.mo then month+1 ;
run ;

/*II.A. Data statements -- mock stand-in for beer_groc_XXXX_YYYY movement files.
  (upstream reads F with a fixed-column informat, $47-51, tied to the byte
  layout of the real IRI extract; that layout doesn't exist for this inline
  mock data, so F is read as plain list input instead -- same variable, same
  downstream NONE/"not NONE" comparison, just not column-anchored) */
data StoreDataRaw ;
    input IRI_KEY WEEK SY GE VEND ITEM UNITS DOLLARS F $ D PR ;
    datalines;
1001 1114 07 3218 012345 000111 120 480.00 NONE 0 0
1002 1114 07 3218 023456 000221 80  360.00 NONE 0 0
1003 1115 07 3218 034567 000331 60  240.00 B    1 1
1004 1115 07 3218 045678 000441 45  202.50 NONE 0 0
1005 1166 07 3218 012345 000112 30  120.00 NONE 0 0
1006 1166 07 3218 023456 000222 95  427.50 F    0 1
1007 1167 07 3218 034567 000332 70  280.00 NONE 0 0
;
run;

proc sort data = StoreDataRaw ;
	by SY GE VEND ITEM ;
proc sort data = Sku2Brand ;
	by SY GE VEND ITEM ;
run ;


/* II.B.	Aggregate to brand */
data StoreDataRawTemp ;
 	merge StoreDataRaw Sku2Brand ;
	by SY GE VEND ITEM ;
	VOL = UNITS*VOL_EQ ;
	if F  NE "NONE" then FEAT = 1 ; else FEAT = 0 ; * feature dummy ;
	if D NE 0 then DISP = 1 ; else DISP = 0 ; * display dummy ;
	if PR NE 0 then PRED = 1 ; else PRED = 0 ; * discount dummy ;
	FVOL = FEAT*VOL ; *volume on any feature ;
	DVOL = DISP*VOL ; *volume on any display ;
	PVOL = PRED*VOL ; *volume on any price discount ;
	if UNITS = . then delete ;
	if BRAND = '' then delete ;
	drop SY GE VEND ITEM VOL_EQ F D PR FEAT DISP PRED;
run ;

proc sort data = StoreDataRawTemp ;
	by IRI_KEY WEEK BRAND ;
run ;

proc summary data = StoreDataRawTemp;
var UNITS DOLLARS VOL FVOL DVOL PVOL;
by IRI_KEY WEEK BRAND ;
output out = Move_Br_St_Wk sum = U D V F I R; *Units-Dollars-Volume-Feature-dIsplay-Reduction ;
run ;

proc datasets ;
	delete sku2brandtemp attributes storedataraw storedatarawtemp ;
run;

* II.C. Aggregate to market ;

proc sort data = Move_Br_St_Wk ;
	by IRI_KEY ;
proc sort data = Store2Market nodup;
	by IRI_KEY ;
run ;

data MoveTemp ;
	merge Move_Br_St_Wk Store2Market ;
	by IRI_key ;
	if U = . then delete ;
	if MARKET_NAME = "." then delete ;
	* for beer category ;
	if MARKET_NAME = "PHILADELPHIA" then delete ;
	if MARKET_NAME = "PROVIDENCE,RI" then delete ;
	if MARKET_NAME = "HARRISBURG/SCRANT" then delete ;
run ;

proc sort data = MoveTemp ;
	by MARKET_NAME BRAND WEEK ;
run ;

proc summary data = MoveTemp ;
    var U D V F I R; *Units-Dollars-Volume-Feature-dIsplay-Reduction ;
    by MARKET_NAME BRAND WEEK ;
    output out = Move_Br_Mkt_Wk sum = U D V F I R;
run ;

proc datasets ;
	delete movetemp Move_br_st_wk;
run;


/* II.D. Aggregate to totals over time */
proc sort data = Move_Br_Mkt_Wk ;
by MARKET_NAME BRAND ;
run ;

proc summary data = Move_Br_Mkt_Wk ;
var U D V F I R; *Units-Dollars-Volume-Feature-dIsplay-Reduction ;
by MARKET_NAME BRAND ;
output out = Move_Br_Mkt_Yr sum = U D V F I R;
run ;


/* E.	Compute measures */
proc summary data = Move_Br_Mkt_Yr ;
var V ;
by MARKET_NAME   ;
output out = mkttot sum = CATVOL ;
run ;

data Move_Br_Mkt_Yr ;
merge Move_Br_Mkt_Yr mkttot ;
by MARKET_NAME ;
MarketShare = V/CATVOL ;
Price = D/(V+1E-12) ;
Feature = F/(V+1E-12) ;
Display = I/(V+1E-12) ;
PriceRed = R/(V+1E-12) ;
drop _type_ _freq_ ;
run ;

/*F.	Merge in Coordinates */
* The coordinates are computed as means of latitude and longitude of stores
within a given IRI market taken from the TD linx data base;
data Coord ;
input MARKET_NAME $1-25 lat lon ;
cards ;
BOSTON                             42.25 -71.17
CHICAGO                            41.84 -87.88
PHOENIX, AZ                        32.85 -111.59
SEATTLE/TACOMA                     47.57 -122.25
;
run ;

proc sort data = Move_Br_Mkt_Yr ;
   by MARKET_NAME ;
proc sort data = Coord ;
   by MARKET_NAME ;
data Move_Br_Mkt_Yr2 ;
   merge Move_Br_Mkt_Yr Coord ;
   by MARKET_NAME ;
   if U=. then delete ;
   if MARKET_NAME = "" then delete ;
   keep MARKET_NAME BRAND MARKETSHARE U D V Price Feature Display PriceRed LAT LON ;
run ;

proc sort data = Move_Br_Mkt_Yr2 ;
by BRAND MARKET_NAME ;
run ;

proc datasets ;
	delete coord mkttot move_br_mkt_wk  ;
run ;

proc print data = Move_Br_Mkt_Yr2 noobs ;
    title "Brand x Market beer aggregation (IRI UPC-store-week -> brand-market-year)";
run ;
