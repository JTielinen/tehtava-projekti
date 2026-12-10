import { Injectable } from '@angular/core';
import { HttpClient } from '@angular/common/http';
import { Observable } from 'rxjs';

@Injectable({
  providedIn: 'root'
})
export class DisneyService {
  private url = 'https://api.disneyapi.dev/character';

  constructor(private http: HttpClient) { }

  getAllCharacters(): Observable<any> {
    return this.http.get<any>(this.url);
  }

  getCharactersByCategory(category: string): Observable<any> {
    return this.http.get<any>(this.url + '?name=' + category);
  }
}
