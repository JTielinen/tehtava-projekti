import { Component, OnInit } from '@angular/core';
import { CommonModule } from '@angular/common';
import { FormsModule } from '@angular/forms';
import { MatExpansionModule } from '@angular/material/expansion';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatInputModule } from '@angular/material/input';
import { MatButtonModule } from '@angular/material/button';
import { DisneyService } from '../services/disney';

@Component({
  selector: 'app-disney',
  standalone: true,
  imports: [
    CommonModule,
    FormsModule,
    MatExpansionModule,
    MatFormFieldModule,
    MatInputModule,
    MatButtonModule
  ],
  templateUrl: './disney.html',
  styleUrl: './disney.css'
})
export class DisneyComponent implements OnInit {
  characters: any[] = [];
  searchName: string = '';

  constructor(private disneyService: DisneyService) { }

  ngOnInit(): void {
    this.getCharacters();
  }

  getCharacters(): void {
    this.disneyService.getAllCharacters().subscribe(result => {
      this.characters = result.data;
    });
  }

  search(): void {
    if (this.searchName.trim() === '') {
      this.getCharacters();
    } else {
      this.disneyService.searchCharacters(this.searchName).subscribe(result => {
        if (Array.isArray(result.data)) {
          this.characters = result.data;
        } else if (result.data) {
          this.characters = [result.data];
        } else {
          this.characters = [];
        }
      });
    }
  }
}