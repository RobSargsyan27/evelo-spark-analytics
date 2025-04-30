-- Which cities or zip codes have the most rides?
SELECT s.district, s.zipcode, COUNT(l.vehicleid) AS total_rides
FROM locks l
JOIN stations s ON l.stationid = s.stationid
GROUP BY s.district, s.zipcode
ORDER BY total_rides DESC;

SELECT count(rideid)
From rides;

SELECT 500!;

--What is the average ride duration per user, and how does it vary across different demographics?
SELECT s.userid,AVG(EXTRACT(EPOCH FROM (r.endtime - r.starttime))) AS avg_ride_seconds, vu.zipcode, vu.city, vu.name
FROM rides r
JOIN subscriptions s ON r.subscriptionid = s.subscriptionid
JOIN velo_users vu ON vu.userid = s.userid
GROUP BY s.userid, s.subscriptionid, vu.zipcode, vu.city, vu.name
ORDER BY avg_ride_seconds DESC;

--Which lock stations are the most and least frequently used?
SELECT
    s.stationid,
    COUNT(l.lockid) AS total_uses, district, street
FROM locks l
JOIN stations s ON l.stationid = s.stationid
GROUP BY l.lockid, s.stationid, district, street
ORDER BY total_uses ;

SELECT
    s.stationid,
    COUNT(l.lockid) AS total_uses, district, street
FROM locks l
JOIN stations s ON l.stationid = s.stationid
GROUP BY s.stationid
ORDER BY total_uses DESC;

--Question 5
SELECT
    s.stationid,
    COUNT(r.rideid) AS total_uses
FROM rides r
JOIN locks l ON l.vehicleid = r.vehicleid
JOIN stations s ON l.stationid = s.stationid
GROUP BY s.stationid''
ORDER BY total_uses DESC;


SELECT distinct(vehicleid)
from rides;


--My question 1
SELECT count(v.bikelotid) as count, b.biketypedescription,s.district
FROM bike_types b
JOIN bikelots bk ON b.biketypeid = bk.biketypeid
JOIN vehicles v ON bk.bikelotid = v.bikelotid
JOIN locks l ON l.vehicleid = v.vehicleid
JOIN stations s on l.stationid = s.stationid
GROUP BY b.biketypedescription, s.district
ORDER BY count desc;


--My question 2
SELECT count(su.userid) as usercount ,s.district
FROM subscriptions su
JOIN rides r ON su.subscriptionid = r.subscriptionid
JOIN public.locks l on r.endlockid = l.lockid
JOIN stations s on l.stationid = s.stationid
GROUP BY s.district
ORDER BY usercount desc;
